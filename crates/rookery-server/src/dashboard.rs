//! Embedded React dashboard static asset serving.
//!
//! Implements `docs/contracts/dashboard-embedding.md` strictly:
//! - Compiled cleanly without the `embed-dashboard` feature (returns 503 with
//!   plain-text build guidance).
//! - With `embed-dashboard`, embeds `dashboard/dist` via `rust-embed`, serves
//!   exact MIME types, `Cache-Control`, and SPA fallback for extensionless paths.
//! - Applies mandatory security headers (CSP, nosniff, DENY, no-referrer) on
//!   every dashboard response.
//! - Never intercepts `/v1/*` or `/worker/*` API routes.

use axum::{
    body::Body,
    http::{header, HeaderValue, Response, StatusCode, Uri},
    response::IntoResponse,
};

use crate::error::ServerError;

/// Strict CSP header mandated by `docs/contracts/dashboard-embedding.md`.
pub const DASHBOARD_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'";

/// Guidance text returned when compiled without `--features embed-dashboard`.
pub const NOT_EMBEDDED_MESSAGE: &str = "Dashboard assets are not embedded in this build; run ./dashboard/build.sh and rebuild with --features embed-dashboard";

#[cfg(feature = "embed-dashboard")]
#[derive(rust_embed::Embed)]
#[folder = "../../dashboard/dist"]
struct DashboardAssets;

/// Serve the dashboard entry point (`GET /`) or asset/SPA route (`GET /{*path}`).
pub async fn serve_dashboard(uri: Uri) -> Response<Body> {
    let raw_path = uri.path().trim_start_matches('/');
    // Never swallow API paths: return structured JSON 404 for unknown API paths.
    if raw_path == "v1"
        || raw_path.starts_with("v1/")
        || raw_path == "worker"
        || raw_path.starts_with("worker/")
    {
        return ServerError::not_found(format!("unknown API route: /{}", raw_path)).into_response();
    }

    let resp = serve_asset_inner(raw_path);
    apply_security_headers(resp)
}

#[cfg(feature = "embed-dashboard")]
fn serve_asset_inner(raw_path: &str) -> Response<Body> {
    let lookup = if raw_path.is_empty() {
        "index.html"
    } else {
        raw_path
    };

    if let Some(file) = DashboardAssets::get(lookup) {
        return asset_response(lookup, file.data.into_owned());
    }

    // SPA client-route fallback only when path has no file extension.
    let has_extension = lookup
        .rsplit('/')
        .next()
        .is_some_and(|seg| seg.contains('.'));
    if !has_extension {
        if let Some(index) = DashboardAssets::get("index.html") {
            return asset_response("index.html", index.data.into_owned());
        }
    }

    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from("Not Found"))
        .unwrap_or_else(|_| StatusCode::NOT_FOUND.into_response())
}

#[cfg(not(feature = "embed-dashboard"))]
fn serve_asset_inner(_raw_path: &str) -> Response<Body> {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(NOT_EMBEDDED_MESSAGE))
        .unwrap_or_else(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())
}

#[cfg(feature = "embed-dashboard")]
fn asset_response(path: &str, bytes: Vec<u8>) -> Response<Body> {
    let content_type = mime_for_path(path);
    let cache_control = if path == "index.html" {
        "no-store"
    } else if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, cache_control)
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// MIME type mapping required by `docs/contracts/dashboard-embedding.md`.
pub fn mime_for_path(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".html") {
        "text/html; charset=utf-8"
    } else if lower.ends_with(".js") || lower.ends_with(".mjs") {
        "application/javascript; charset=utf-8"
    } else if lower.ends_with(".css") {
        "text/css; charset=utf-8"
    } else if lower.ends_with(".svg") {
        "image/svg+xml"
    } else if lower.ends_with(".json") {
        "application/json; charset=utf-8"
    } else if lower.ends_with(".ico") {
        "image/x-icon"
    } else if lower.ends_with(".map") {
        "application/json; charset=utf-8"
    } else {
        "application/octet-stream"
    }
}

fn apply_security_headers(mut response: Response<Body>) -> Response<Body> {
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(DASHBOARD_CSP),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mime_types_match_contract() {
        assert_eq!(mime_for_path("index.html"), "text/html; charset=utf-8");
        assert_eq!(
            mime_for_path("assets/app-123.js"),
            "application/javascript; charset=utf-8"
        );
        assert_eq!(mime_for_path("assets/app.css"), "text/css; charset=utf-8");
        assert_eq!(mime_for_path("logo.svg"), "image/svg+xml");
        assert_eq!(
            mime_for_path("manifest.json"),
            "application/json; charset=utf-8"
        );
        assert_eq!(mime_for_path("favicon.ico"), "image/x-icon");
        assert_eq!(
            mime_for_path("app.js.map"),
            "application/json; charset=utf-8"
        );
        assert_eq!(mime_for_path("file.bin"), "application/octet-stream");
    }
}
