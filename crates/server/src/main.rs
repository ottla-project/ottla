mod alerts;
mod api;
mod audit;
mod auth;
mod cli;
mod config;
mod error;
mod filter;
mod guard;
mod ldap;
mod masking;
mod mcp;
mod metrics;
mod msgindex;
mod oauth;
mod odd;
mod oidc;
mod push;
mod rbac;
mod registry;
mod saml;
mod scrape;
mod state;
mod stats;
mod web;

use axum::Router;
use clap::Parser;
use tower_http::trace::TraceLayer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    ottla_serde::limit_avro();
    match cli::Cli::parse().command {
        None | Some(cli::Command::Serve) => {}
        Some(cli::Command::SqlWorker) => return api::sql::worker(),
        Some(cli::Command::HashPassword) => {
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            println!("{}", auth::hash_password(line.trim_end_matches(['\n', '\r']))?);
            return Ok(());
        }
        Some(cli::Command::NewToken) => {
            let (token, hash) = auth::new_api_token()?;
            println!("token: {token}\nhash:  {hash}\n\nThe token is shown once. Put the hash under [[auth.tokens]] in ottla.toml.");
            return Ok(());
        }
        Some(cli::Command::Openapi) => {
            println!("{}", serde_json::to_string_pretty(&api::openapi::document())?);
            return Ok(());
        }
        Some(command) => return cli::run(command).await,
    }

    tracing_subscriber::fmt::init();
    let cfg = config::Config::load()?;
    let (listen, tls, base) = (cfg.listen.clone(), cfg.tls.clone(), cfg.base_path.clone());
    let state = state::Shared::new(state::AppState::new(cfg)?);
    stats::spawn(state.clone());
    push::spawn(state.clone());
    odd::spawn(state.clone());
    msgindex::spawn(state.clone());

    let app = Router::new()
        .nest("/api", api::router())
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route("/metrics", axum::routing::get(metrics::get))
        .route("/mcp", axum::routing::post(mcp::post).get(mcp::get))
        .route("/.well-known/oauth-protected-resource", axum::routing::get(oauth::metadata))
        .route("/.well-known/oauth-protected-resource/mcp", axum::routing::get(oauth::metadata))
        .fallback(web::serve);
    // Under a base path the whole server moves there; the root only points at it, and answers health checks.
    let app = match base {
        Some(base) => {
            let home = format!("{base}/");
            Router::new()
                .nest(&base, app)
                .route(&home, axum::routing::get(web::serve))
                .route("/healthz", axum::routing::get(|| async { "ok" }))
                .route("/", axum::routing::get(move || async move { axum::response::Redirect::temporary(&home) }))
        }
        None => app,
    };
    let app = app.layer(axum::middleware::from_fn_with_state(state.clone(), guard::guard)).layer(TraceLayer::new_for_http()).with_state(state);

    let Some(tls) = tls else {
        let listener = tokio::net::TcpListener::bind(&listen).await?;
        tracing::info!("listening on http://{listen}");
        axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await?;
        return Ok(());
    };
    use anyhow::Context;
    let addr = tokio::net::lookup_host(&listen).await?.next().with_context(|| format!("listen = {listen:?} names no address"))?;
    let pem = axum_server::tls_rustls::RustlsConfig::from_pem_file(&tls.cert, &tls.key).await.with_context(|| format!("[tls]: cannot load {} and {}", tls.cert, tls.key))?;
    tracing::info!("listening on https://{listen}");
    axum_server::bind_rustls(addr, pem).serve(app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await?;
    Ok(())
}
