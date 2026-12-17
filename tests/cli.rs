use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_b2-weight-transfer"))
        .args(args)
        .env_clear()
        .current_dir(std::env::temp_dir())
        .output()
        .unwrap()
}

#[test]
fn help_describes_the_weight_staging_workflow_without_credentials() {
    let output = run(&["--help"]);
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    for command in ["push", "pull", "demo", "clean-demo"] {
        assert!(stdout.contains(command), "help should describe {command}");
    }
    assert!(output.stderr.is_empty());
}

#[test]
fn pull_rejects_traversal_before_trying_to_authorize() {
    let output = run(&[
        "pull",
        "--prefix",
        "example/../other/",
        "--model",
        "example",
        "--version",
        "v1",
        "--destination",
        "unused",
        "--host",
        "example",
        "--ceiling-mbps",
        "25",
    ]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "an invalid prefix is a usage error"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("invalid prefix"),
        "expected prefix validation: {stderr}"
    );
    assert!(output.stdout.is_empty() && !stderr.contains("B2_APPLICATION_KEY"));
}

#[test]
fn pull_rejects_a_zero_network_ceiling() {
    let output = run(&[
        "pull",
        "--prefix",
        "example/root/",
        "--model",
        "example",
        "--version",
        "v1",
        "--destination",
        "unused",
        "--host",
        "example",
        "--ceiling-mbps",
        "0",
    ]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "zero is not a usable network ceiling"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("ceiling"),
        "expected ceiling validation: {stderr}"
    );
}

#[test]
fn missing_b2_configuration_names_the_missing_variable() {
    let output = run(&[
        "push",
        "--prefix",
        "example/root/",
        "--model",
        "example",
        "--version",
        "v1",
        "weights.bin",
    ]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "missing configuration is a usage error"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("B2_APPLICATION_KEY_ID"),
        "expected key configuration help: {stderr}"
    );
    assert!(output.stdout.is_empty());
}

#[test]
fn push_rejects_a_manifest_name_used_as_input() {
    let output = run(&[
        "push",
        "--prefix",
        "example/root/",
        "--model",
        "example",
        "--version",
        "v1",
        "manifest.json",
    ]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "the manifest name is reserved"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("reserved file name"),
        "expected reserved-name error: {stderr}"
    );
}
