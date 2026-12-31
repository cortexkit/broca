use std::path::Path;

/// When the program adds a new wire opening, account routing must either use an existing
/// capability-bearing route or have a test that checks the new route's capabilities.
#[test]
fn routing_open_inventory_names_every_management_opening_in_the_program() {
    let expected = [
        ("account_routing.rs", "route_open_account_within"),
        ("account_routing_scope.rs", "scoped_account_route"),
        ("bus_events_nats.rs", "route_open_management_within"),
        ("client.rs", "route_open_classifier_within"),
        ("client.rs", "route_open_management"),
        ("client.rs", "route_open_management_within"),
        ("main.rs", "SubcRoutingTransport::new"),
        ("spend_budget.rs", "route_open_budget_within"),
        ("spend_budget.rs", "route_open_spending_within"),
        ("usage_observe.rs", "SubcRoutingTransport::new"),
    ];
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    openings(&root, &root, &mut found);
    found.sort_unstable();
    assert_eq!(
        found,
        expected.map(|(file, api)| (file.to_owned(), api.to_owned()))
    );
}

fn openings(root: &Path, dir: &Path, found: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            if name != "tests" && !name.ends_with("_tests") {
                openings(root, &path, found);
            }
        } else if name.ends_with(".rs")
            && name != "tests.rs"
            && !name.ends_with("_tests.rs")
            && !name.starts_with("test_")
        {
            let file = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let source = std::fs::read_to_string(path).unwrap();
            for line in source
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
            {
                let open = line
                    .split_once(".route_open_")
                    .and_then(|(_, tail)| tail.split_once('('))
                    .map(|(suffix, _)| format!("route_open_{suffix}"));
                let open = open.or_else(|| {
                    [
                        (".scoped_account_route(", "scoped_account_route"),
                        ("SubcRoutingTransport::new(", "SubcRoutingTransport::new"),
                    ]
                    .into_iter()
                    .find_map(|(call, api)| line.contains(call).then(|| api.to_owned()))
                });
                if let Some(api) = open {
                    found.push((file.clone(), api));
                }
            }
        }
    }
}
