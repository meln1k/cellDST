use super::{read_project, VarOverrides};

/// `read_project` on script `b`, an unbundled Worker, with `extra` spliced
/// into its config.
fn read_b(extra: &str) -> anyhow::Result<super::Project> {
    let project = tempfile::tempdir().unwrap();
    let config = project.path().join("wrangler.json");
    std::fs::write(project.path().join("b.js"), "export default {};\n").unwrap();
    std::fs::write(
        &config,
        format!(r#"{{ "name": "b", "main": "b.js", "no_bundle": true, {extra} }}"#),
    )
    .unwrap();
    read_project(&config, project.path(), &VarOverrides::None)
}

fn durable_object(binding: &str) -> String {
    format!(
        r#""durable_objects": {{ "bindings": [{{ "name": "COUNTER", "class_name": "Counter"{binding} }}] }}"#
    )
}

/// A binding counts its class as one the deploying script exports, so a
/// `script_name` naming another script is refused (denoland/celld#312): a
/// node that loaded both scripts would find the class exported twice and
/// refuse to start.
#[test]
fn a_binding_names_only_its_own_script() {
    for (binding, refusal) in [
        (r#", "script_name": "a""#, Some(r#"sets `script_name` "a""#)),
        (r#", "script_name": 5"#, Some("non-string `script_name`")),
        (
            r#", "environment": "staging""#,
            Some("declares `environment`"),
        ),
        (r#", "script_name": "b""#, None),
        ("", None),
    ] {
        match (read_b(&durable_object(binding)), refusal) {
            (Ok(project), None) => assert_eq!(project.do_classes, ["Counter"], "{binding}"),
            (Err(error), Some(refusal)) => {
                let error = format!("{error:#}");
                assert!(
                    error.contains("durable object binding COUNTER") && error.contains(refusal),
                    "{binding}: {error}"
                );
            }
            (Ok(_), Some(refusal)) => panic!("{binding}: accepted, expected {refusal:?}"),
            (Err(error), None) => panic!("{binding}: refused: {error:#}"),
        }
    }
}

/// A workflow reads `script_name` as a binding does: a non-string one was
/// ignored.
#[test]
fn a_workflow_refuses_a_non_string_script_name() {
    let error = read_b(
        r#""workflows": [{ "name": "flow", "binding": "FLOW", "class_name": "Flow", "script_name": 5 }]"#,
    )
    .err()
    .expect("a non-string `script_name` is refused");
    assert!(
        format!("{error:#}").contains(r#"workflow "flow" has a non-string `script_name`"#),
        "{error:#}"
    );
}
