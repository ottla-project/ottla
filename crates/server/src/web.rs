//! The built frontend, compiled into the binary (read from disk in debug builds).

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};

use crate::state::AppState;

#[derive(rust_embed::RustEmbed)]
#[folder = "../../web/dist"]
struct Assets;

/// The page with a `<base>`: its assets are relative, and the app reads its path prefix from it.
fn page(html: &[u8], base_path: &str) -> Vec<u8> {
    String::from_utf8_lossy(html).replacen("<head>", &format!("<head>\n    <base href=\"{base_path}/\" />"), 1).into_bytes()
}

/// Unknown paths get index.html so client-side routes survive a reload.
pub async fn serve(State(s): State<Arc<AppState>>, uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    let (path, data) = match Assets::get(path).filter(|_| path != "index.html") {
        Some(file) => (path, file.data.into_owned()),
        None => match Assets::get("index.html") {
            Some(file) => ("index.html", page(&file.data, &s.base_path)),
            None => return (StatusCode::NOT_FOUND, "frontend not built: run pnpm build in web/").into_response(),
        },
    };
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    // Vite fingerprints everything under assets/.
    let cache = if path.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
    ([(CONTENT_TYPE, mime.as_ref()), (CACHE_CONTROL, cache)], Body::from(data)).into_response()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_page_names_its_base() {
        let html = b"<html><head><title>x</title></head></html>";
        assert_eq!(super::page(html, "/ottla"), b"<html><head>\n    <base href=\"/ottla/\" /><title>x</title></head></html>");
        assert!(String::from_utf8(super::page(html, "")).unwrap().contains("<base href=\"/\" />"));
    }
}
