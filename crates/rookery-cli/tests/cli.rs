//! Smoke tests for the `rookery` binary.

use assert_cmd::Command;

#[test]
fn prints_version() {
    let out = Command::cargo_bin("rookery")
        .unwrap()
        .arg("--version")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.starts_with("rookery "), "{stdout}");
    assert!(stdout.contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn prints_help() {
    let out = Command::cargo_bin("rookery")
        .unwrap()
        .arg("--help")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("Usage: rookery"), "{stdout}");
}

#[test]
fn json_version_reports_api_version() {
    let out = Command::cargo_bin("rookery")
        .unwrap()
        .arg("--json")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("\"api_version\":\"v1\""), "{stdout}");
}
