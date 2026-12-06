use arrow_flight::flight_service_server::FlightServiceServer;
use std::env;
use std::sync::Arc;
use tonic::transport::Server;
use tracing::{error, info, warn};

mod backend;
mod clickhouse_backend;
mod flight_error;
mod flight_service;
mod iceberg_store;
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

    // 按 KLINE_BACKEND 选择读后端：clickhouse（默认）/ iceberg（kline 直读 parquet，
    // factor 缓存仍走 ClickHouse）。TDengine 后端已移除。
    let backend_name = env::var("KLINE_BACKEND").unwrap_or_else(|_| "clickhouse".to_string());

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

    // ClickHouse 热库连接（Arrow Flight :8125）。iceberg 分支只覆盖 kline 读路径，
    // factor 缓存仍走此连接，见下方 match。
    let db: Arc<dyn crate::backend::KlineBackend> = match backend_name.as_str() {
        "clickhouse" | "iceberg" => {
            let url = env::var("CLICKHOUSE_FLIGHT_URL").unwrap_or_else(|_| {
                error!("KLINE_BACKEND={backend_name} requires CLICKHOUSE_FLIGHT_URL (grpc+tcp://host:8125)");
                std::process::exit(1);
            });
            let user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "root".to_string());
            let pass = env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();
            let ch_database = env::var("CH_DATABASE").unwrap_or_else(|_| "market".to_string());
            match clickhouse_backend::ClickHouseBackend::connect(&url, &user, &pass, factor_db.clone(), ch_database.clone()).await {
                Ok(b) => {
                    info!("ClickHouse connected: flight={url} factor_db={factor_db} kline_db={ch_database}");
                    Arc::new(b)
                }
                Err(e) => {
                    error!("Failed to connect ClickHouse ({url}): {e}");
                    std::process::exit(1);
                }
            }
        }
        other => {
            error!("Unknown KLINE_BACKEND={other} (expected clickhouse or iceberg; tdengine backend has been removed)");
            std::process::exit(1);
        }
    };

    // KLINE_BACKEND=iceberg 时 kline 查询改走 Iceberg/Parquet warehouse，
    // factor 缓存与 ClickHouse 连接共用。
    let iceberg = match backend_name.as_str() {
        "iceberg" => {
            let dir = env::var("ICEBERG_KLINE_DIR").unwrap_or_else(|_| {
                error!("KLINE_BACKEND=iceberg requires ICEBERG_KLINE_DIR");
                std::process::exit(1);
            });
            info!("kline backend = iceberg, data_root = {}", dir);
            Some(Arc::new(iceberg_store::IcebergStore::new(dir)))
        }
        _ => {
            info!("kline backend = {}", backend_name);
            None
        }
    };

    // Start Flight service
    let service = KlineFlightService::new(db, iceberg);
    let svc = FlightServiceServer::new(service);
    let addr = addr.parse()?;
    info!("Starting Flight server on {}", addr);

    Server::builder().add_service(svc).serve(addr).await?;

    Ok(())
}
