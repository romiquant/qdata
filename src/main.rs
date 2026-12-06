use arrow_flight::flight_service_server::FlightServiceServer;
use std::env;
use std::sync::Arc;
use tonic::transport::Server;
use tracing::{error, info, warn};

mod backend;
mod clickhouse_backend;
mod flight_error;
mod flight_service;
mod kline_processor;
mod redis_client;

use flight_service::KlineFlightService;
use redis_client::init_redis;
use tracing_subscriber::FmtSubscriber;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    let subscriber = FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO) // 设置日志级别
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    info!("Application starting");

    // FACTOR_DB：factor 缓存库名（ClickHouse）。
    let factor_db = env::var("FACTOR_DB")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            error!("FACTOR_DB is required (e.g. FACTOR_DB=market)");
            std::process::exit(1);
        });

    let addr = env::var("FLIGHT_ADDR").unwrap_or_else(|_| "0.0.0.0:50001".to_string());
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());

    // Initialize Redis
    if let Err(e) = init_redis(&redis_url).await {
        error!("Failed to initialize Redis at {}: {}", redis_url, e);
        warn!("Redis initialization failed; service continues without Redis cache");
    } else {
        info!("Redis initialized: {}", redis_url);
    }

    // ClickHouse 热库连接（Arrow Flight :8125）。qdata 读路径统一走 ClickHouse
    // kline_view（冷热混合视图：热分支 kline 表，冷分支由 ClickHouse icebergLocal
    // 读归档 Parquet）。TDengine 与 qdata 直读 Parquet 后端均已移除。
    let url = env::var("CLICKHOUSE_FLIGHT_URL").unwrap_or_else(|_| {
        error!("CLICKHOUSE_FLIGHT_URL is required (grpc+tcp://host:8125)");
        std::process::exit(1);
    });
    let user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "root".to_string());
    let pass = env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();
    let ch_database = env::var("CH_DATABASE").unwrap_or_else(|_| "market".to_string());
    let db: Arc<dyn crate::backend::KlineBackend> =
        match clickhouse_backend::ClickHouseBackend::connect(&url, &user, &pass, factor_db.clone(), ch_database.clone()).await {
            Ok(b) => {
                info!("ClickHouse connected: flight={url} factor_db={factor_db} kline_db={ch_database}");
                Arc::new(b)
            }
            Err(e) => {
                error!("Failed to connect ClickHouse ({url}): {e}");
                std::process::exit(1);
            }
        };
    info!("kline backend = clickhouse");

    // Start Flight service
    let service = KlineFlightService::new(db);
    let svc = FlightServiceServer::new(service);
    let addr = addr.parse()?;
    info!("Starting Flight server on {}", addr);

    Server::builder().add_service(svc).serve(addr).await?;

    Ok(())
}
