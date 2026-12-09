// SPDX-License-Identifier: MIT

//! The `fulfilment-service` binary: reads the config contract, migrates the
//! database, then serves the HTTP API and runs the Kafka
//! consumers until SIGTERM or SIGINT. A consumer or
//! server that stops by itself stops the service, non-zero (Scala
//! `KafkaConsumers.watched`).

use fulfilment_service::clients::{self, Orders};
use fulfilment_service::config::{self, Config};
use fulfilment_service::domain::OperatorAuth;
use fulfilment_service::journey;
use fulfilment_service::server::{self, AppState};
use fulfilment_service::store::PgTasks;
use fulfilment_service::{consumers, db, lifecycle};
use kafka_client::supervised::ConsumerTelemetry;
use service_basics::{environment, runtime, shutdown};
use std::process::ExitCode;
use telemetry::logging::Logger;
use telemetry::metrics::Metrics;
use telemetry::tracing::{SdkTracer, Tracing};
use tokio::sync::watch;

fn main() -> ExitCode {
    let config = match config::from_env(&environment::variables()) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{SERVICE}: {error}");
            return ExitCode::FAILURE;
        }
    };
    // Built outside the async runtime: the OTLP exporter's blocking HTTP
    // client must not be created (or dropped) on a runtime thread.
    let tracing = match Tracing::new(
        &config.service_name,
        config.tracing.otlp_endpoint.as_deref(),
        config.tracing.sampling_ratio,
    ) {
        Ok(tracing) => tracing,
        Err(error) => {
            eprintln!("{SERVICE}: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match runtime::multi_thread() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("{SERVICE}: can't start the async runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let code = runtime.block_on(serve(&config, tracing.tracer()));
    drop(runtime);
    tracing.shutdown();
    code
}

/// The service's name in its stderr lines and SIGTERM warning.
const SERVICE: &str = "fulfilment-service";

async fn serve(config: &Config, tracer: SdkTracer) -> ExitCode {
    let pool = match db::connect(&config.postgres).await {
        Ok(pool) => pool,
        Err(error) => {
            eprintln!(
                "{SERVICE}: database {}:{}/{} unreachable: {error}",
                config.postgres.host, config.postgres.port, config.postgres.database
            );
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = db::migrate(&pool).await {
        eprintln!("{SERVICE}: database migration failed: {error}");
        return ExitCode::FAILURE;
    }
    let logger = Logger::stdout(&config.service_name);
    let (port, metrics_port) = (config.port.to_string(), config.metrics_port.to_string());
    logger.info(
        &[("port", &port), ("metrics_port", &metrics_port)],
        "fulfilment-service starting",
    );
    let metrics = Metrics::new(&config.service_name);
    let orders = match clients::resilient(tracer.clone(), &metrics) {
        Ok(client) => Orders::new(&config.order_url, client),
        Err(error) => {
            eprintln!("{SERVICE}: can't build the HTTP client: {error}");
            return ExitCode::FAILURE;
        }
    };
    // One set of instruments: the API's, the store's, the client's and the
    // consumers' are served together on the metrics port.
    let store = PgTasks::new(pool, &metrics);
    let state = AppState {
        store: store.clone(),
        auth: OperatorAuth::new(&config.operator_token, &config.operator_id),
        logger: logger.clone(),
        metrics: metrics.clone(),
        tracer: tracer.clone(),
    };
    let (stop, stopped) = watch::channel(false);
    let sampled = store.clone();
    tokio::spawn(journey::sample(
        journey::BacklogGauges::new(&metrics),
        journey::SAMPLE_EVERY,
        move || {
            let store = sampled.clone();
            async move { store.backlog().await }
        },
        stopped.clone(),
    ));
    let telemetry = ConsumerTelemetry {
        tracer,
        logger: logger.clone(),
        metrics,
    };
    let server = {
        let (port, metrics_port, simulation, mut stopped) = (
            config.port,
            config.metrics_port,
            config.simulation_enabled,
            stopped.clone(),
        );
        async move {
            let until_stopped = async move {
                let _ = stopped.wait_for(|stop| *stop).await;
            };
            server::run(port, metrics_port, state, simulation, until_stopped).await
        }
    };
    let consumers = {
        let bootstrap = config.kafka_bootstrap.clone();
        async move { consumers::run(&bootstrap, store, orders, telemetry, stopped).await }
    };
    let signal = shutdown::signal(SERVICE);
    if Box::pin(lifecycle::run_until_stopped(
        server, consumers, signal, stop, &logger,
    ))
    .await
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
