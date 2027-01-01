//! Features that change their key, their id or only their strategies (featurehub-protocol.yaml `repository`).

use std::sync::Arc;

use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;
use serde_json::{json, Value};

use super::server::*;
use crate::provider::ProviderEvent;
use crate::transport::{Transport, TransportTarget};
use crate::*;

/// Gives no features itself.
struct Silent;

#[async_trait]
impl Transport for Silent {
    async fn start(&self) {}
    async fn context_changed(&self) {}
    fn close(&self) {}
}

async fn holding(features: Value) -> FeatureHubProvider {
    let mut provider = builder().transport(|_: TransportTarget| Silent).build().unwrap();
    provider.repository().apply_event("features", &features.to_string());
    provider.initialize(&EvaluationContext::default()).await;
    provider
}

fn named(id: &str, key: &str, version: i64) -> Value {
    json!({"id": id, "key": key, "version": version, "type": "STRING", "value": format!("{key} {version}")})
}

fn typed(feature: &Value) -> FeatureState {
    serde_json::from_value(feature.clone()).unwrap()
}

/// Every key held, with its id, sorted.
fn held(repository: &FeatureRepository) -> Vec<(String, String)> {
    let mut held: Vec<_> = repository.features().iter().map(|f| (f.key.clone(), f.id.clone())).collect();
    held.sort();
    held
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected.iter().map(|&(key, id)| (key.into(), id.into())).collect()
}

fn changed(keys: &[&str]) -> ProviderEvent {
    ProviderEvent::ConfigurationChanged { flags_changed: keys.iter().map(|&key| key.into()).collect() }
}

#[tokio::test]
async fn a_renamed_feature_moves_to_its_new_key() {
    // FeatureHub gives a renamed feature no new version
    for version in [1, 2] {
        for single in [false, true] {
            for deleted_as in ["always-wonder", "keep-silent"] {
                let what = format!("version {version}, single {single}, deleted as {deleted_as}");
                let mut before = named("1", "keep-silent", 1);
                before["value"] = json!("uni");
                let mut after = named("1", "always-wonder", version);
                after["value"] = json!("uni");
                let provider = holding(json!([before, named("9", "tofu", 1)])).await;
                let mut events = provider.events();
                let read = |key: &'static str| {
                    let provider = provider.clone();
                    async move {
                        let context = EvaluationContext::default();
                        provider.resolve_string_value(key, &context).await.ok().map(|found| found.value)
                    }
                };
                assert_eq!(
                    (read("keep-silent").await, read("always-wonder").await),
                    (Some("uni".into()), None)
                );

                let repository = provider.repository();
                for _ in 0..2 {
                    if single {
                        repository.apply_event("feature", &after.to_string());
                    } else {
                        let all = json!([after, named("9", "tofu", 1)]);
                        repository.apply_event("features", &all.to_string());
                    }
                }
                assert_eq!(
                    (read("keep-silent").await, read("always-wonder").await),
                    (None, Some("uni".into()))
                );
                assert_eq!(events.try_recv(), Ok(changed(&["always-wonder", "keep-silent"])), "{what}");
                assert!(events.try_recv().is_err(), "once: {what}");

                repository.apply_event("delete_feature", &json!({"id": "1", "key": deleted_as}).to_string());
                assert_eq!(held(repository), pairs(&[("tofu", "9")]), "{what}");
                assert_eq!(events.try_recv(), Ok(changed(&["always-wonder"])), "{what}");
            }
        }
    }
}

#[tokio::test]
async fn a_late_update_from_before_a_rename_changes_nothing() {
    let provider = holding(json!([named("1", "always-wonder", 2)])).await;
    let mut events = provider.events();
    let old = named("1", "keep-silent", 1);
    provider.repository().apply_event("feature", &old.to_string());
    // a store's set may be out of date too
    provider.repository().set_features(vec![typed(&old)], Source::Store("juad"));
    assert_eq!(held(provider.repository()), pairs(&[("always-wonder", "1")]));
    assert!(events.try_recv().is_err());
    // but FeatureHub's own set is the latest there is
    provider.repository().set_features(vec![typed(&old)], Source::FeatureHub);
    assert_eq!(held(provider.repository()), pairs(&[("keep-silent", "1")]));
}

#[tokio::test]
async fn a_rename_to_a_key_in_use_or_one_that_is_used_again() {
    let start = json!([named("1", "ling", 3), named("2", "orm", 3)]);
    let single = |id: &'static str, key: &'static str, version| (true, vec![named(id, key, version)]);
    for (what, (single, given), store, source) in [
        // the feature that holds the new key is newer, so neither key changes
        ("rejected", single("1", "orm", 1), &[("ling", "1"), ("orm", "2")][..], None),
        ("older than the one there", single("1", "orm", 2), &[("ling", "1"), ("orm", "2")], None),
        ("newer than both", single("1", "orm", 4), &[("orm", "1")], None),
        (
            "swapped",
            // from a store, at the same versions, this is from before the features got the keys they have
            (false, vec![named("1", "orm", 3), named("2", "ling", 3)]),
            &[("ling", "1"), ("orm", "2")],
            Some(&[("ling", "2"), ("orm", "1")][..]),
        ),
        (
            "the old key is another feature's now",
            (false, vec![named("1", "kwong", 4), named("3", "ling", 1), named("2", "orm", 3)]),
            &[("kwong", "1"), ("ling", "3"), ("orm", "2")],
            None,
        ),
        (
            "a set with an older version",
            (false, vec![named("1", "kwong", 1), named("2", "orm", 3)]),
            &[("ling", "1"), ("orm", "2")],
            Some(&[("kwong", "1"), ("orm", "2")][..]),
        ),
    ] {
        for from in [Source::FeatureHub, Source::Store("juad")] {
            let repository = holding(start.clone()).await.repository().clone();
            let given: Vec<_> = given.iter().map(typed).collect();
            let from_store = from != Source::FeatureHub;
            if single {
                repository.set_feature(given[0].clone(), from);
            } else {
                repository.set_features(given, from);
            }
            let expected = if from_store { store } else { source.unwrap_or(store) };
            assert_eq!(held(&repository), pairs(expected), "{what}, from a store: {from_store}");
        }
    }
}

#[tokio::test]
async fn a_late_delete_leaves_the_feature_made_again() {
    let old = named("1", "ling-orm", 5);
    let new = named("2", "ling-orm", 1);
    for how in ["deleted", "left out", "replaced"] {
        let repository = holding(json!([old])).await.repository().clone();
        match how {
            "deleted" => {
                repository.apply_event("delete_feature", &old.to_string());
                repository.apply_event("feature", &new.to_string());
            }
            "left out" => {
                repository.apply_event("features", "[]");
                repository.apply_event("feature", &new.to_string());
            }
            _ => {
                repository.apply_event("features", &json!([new]).to_string());
            }
        }
        repository.apply_event("delete_feature", &old.to_string());
        assert_eq!(held(&repository), pairs(&[("ling-orm", "2")]), "{how}");
        repository.apply_event("delete_feature", &new.to_string());
        assert_eq!(held(&repository), [], "{how}");
    }
}

#[tokio::test]
async fn different_strategies_at_the_same_version_are_a_change() {
    let with = |strategies: Value| {
        let mut feature = named("1", "kwong-pastry", 1);
        feature["strategies"] = strategies;
        feature
    };
    let for_user = |name: &str| {
        with(json!([{"id": name, "value": format!("for {name}"), "attributes": [
            {"conditional": "EQUALS", "fieldName": "userkey", "type": "STRING", "values": [name]}
        ]}]))
    };
    for single in [false, true] {
        let provider = holding(json!([for_user("ling")])).await;
        let mut events = provider.events();
        let send = |feature: &Value| {
            let (name, data) =
                if single { ("feature", feature.clone()) } else { ("features", json!([feature])) };
            provider.repository().apply_event(name, &data.to_string());
        };
        let read = |name: &'static str| {
            let provider = provider.clone();
            async move {
                let context = EvaluationContext::default().with_targeting_key(name);
                provider.resolve_string_value("kwong-pastry", &context).await.unwrap().value
            }
        };
        assert_eq!(read("ling").await, "for ling");
        send(&for_user("orm"));
        assert_eq!((read("ling").await, read("orm").await), ("kwong-pastry 1".into(), "for orm".into()));
        assert_eq!(events.try_recv(), Ok(changed(&["kwong-pastry"])));
        send(&for_user("orm"));
        assert!(events.try_recv().is_err(), "the same strategies");
        // no strategies, however that is written
        send(&with(json!([])));
        assert_eq!(events.try_recv(), Ok(changed(&["kwong-pastry"])));
        send(&with(Value::Null));
        send(&named("1", "kwong-pastry", 1));
        assert!(events.try_recv().is_err(), "none is none");
    }
}

#[tokio::test]
async fn a_new_id_alone_can_change_a_percentage() {
    let with_id = |id: &str| {
        json!([{"id": id, "key": "ling-orm", "version": 1, "type": "STRING", "value": "out",
                "strategies": [{"id": "half", "value": "in", "percentage": 500_000}]}])
    };
    let provider = holding(with_id("1")).await;
    let mut moved = 0;
    for name in ["ling", "orm", "chago", "fiona", "uni", "tofu", "char-siu", "juad"] {
        provider.repository().set_features(vec![typed(&with_id("1")[0])], Source::FeatureHub);
        let context = EvaluationContext::default().with_targeting_key(name);
        let before = provider.resolve_string_value("ling-orm", &context).await.unwrap().value;
        let mut events = provider.events();
        provider.repository().set_features(vec![typed(&with_id("2")[0])], Source::FeatureHub);
        assert_eq!(events.try_recv(), Ok(changed(&["ling-orm"])));
        let after = provider.resolve_string_value("ling-orm", &context).await.unwrap().value;
        moved += usize::from(before != after);
    }
    assert!(moved > 0, "someone must fall on the other side");
}

/// FeatureHub renames a feature, and changes its type, without a new version, so a store can have the copy from before
/// (conformance `renamed-feature-store`).
#[tokio::test]
async fn a_stores_old_copy_does_not_undo_a_rename_or_a_change_of_type() {
    let store = || Source::Store("juad");
    let give = |repository: &FeatureRepository, single: bool, feature: &Value| {
        if single {
            repository.set_feature(typed(feature), store());
        } else {
            repository.set_features(vec![typed(feature)], store());
        }
    };
    let current = named("1", "always-wonder", 1);
    let mut other_type = named("1", "always-wonder", 1);
    other_type["type"] = json!("NUMBER");
    other_type["value"] = json!(7);

    for single in [false, true] {
        for old in [&named("1", "keep-silent", 1), &other_type] {
            let provider = holding(json!([current])).await;
            let (repository, mut events) = (provider.repository(), provider.events());
            give(repository, single, old);
            assert_eq!(repository.features(), [Arc::new(typed(&current))], "single {single}: {old}");
            assert!(events.try_recv().is_err(), "single {single}: {old}");

            give(repository, single, &named("1", "kwong-pastry", 2));
            assert_eq!(held(repository), pairs(&[("kwong-pastry", "1")]), "a newer version is applied");
            assert_eq!(events.try_recv(), Ok(changed(&["always-wonder", "kwong-pastry"])));
        }
    }

    // before FeatureHub's own features, the store's are as good as any; then FeatureHub's rename them
    let repository = FeatureRepository::new();
    give(&repository, false, &named("1", "tofu", 1));
    give(&repository, false, &named("1", "keep-silent", 1));
    assert_eq!(held(&repository), pairs(&[("keep-silent", "1")]));
    repository.set_features(vec![typed(&current)], Source::FeatureHub);
    assert_eq!(held(&repository), pairs(&[("always-wonder", "1")]));
}

#[tokio::test]
async fn a_renamed_feature_keeps_its_key_when_a_store_has_another_with_it() {
    let current = named("1", "always-wonder", 1);
    let stale = named("1", "keep-silent", 1);
    for version in [1, 5] {
        let deleted = named("2", "always-wonder", version);
        for set in [[&stale, &deleted], [&deleted, &stale]] {
            let provider = holding(json!([current])).await;
            let mut events = provider.events();
            let set: Vec<_> = set.into_iter().map(typed).collect();
            provider.repository().set_features(set, Source::Store("juad"));
            assert_eq!(provider.repository().features(), [Arc::new(typed(&current))], "version {version}");
            assert!(events.try_recv().is_err(), "version {version}");
        }
    }

    // the old key is free for a feature made since, wherever the store has it
    let made_since = named("3", "keep-silent", 1);
    for set in [[&stale, &made_since], [&made_since, &stale]] {
        let provider = holding(json!([current])).await;
        let set: Vec<_> = set.into_iter().map(typed).collect();
        provider.repository().set_features(set, Source::Store("juad"));
        assert_eq!(held(provider.repository()), pairs(&[("always-wonder", "1"), ("keep-silent", "3")]));
    }
}

/// FeatureHub has renamed one feature, and then given its old key to another: the store has both from before.
#[tokio::test]
async fn a_stores_old_copies_leave_a_key_that_was_passed_on() {
    let current = json!([named("1", "always-wonder", 1), named("2", "keep-silent", 1)]);
    let expected = pairs(&[("always-wonder", "1"), ("keep-silent", "2")]);
    let old = [named("1", "keep-silent", 1), named("2", "tofu", 1)];
    for order in [[0, 1], [1, 0]] {
        for single in [false, true] {
            let provider = holding(current.clone()).await;
            let mut events = provider.events();
            let set: Vec<_> = order.iter().map(|index| typed(&old[*index])).collect();
            if single {
                set.into_iter().for_each(|one| provider.repository().set_feature(one, Source::Store("juad")));
            } else {
                provider.repository().set_features(set, Source::Store("juad"));
            }
            assert_eq!(held(provider.repository()), expected, "{order:?}, single: {single}");
            assert!(events.try_recv().is_err(), "{order:?}, single: {single}");
        }
    }
}

/// While a new context's features are awaited, the ones held are the last context's: a store's set must not make them
/// the new one's, renamed or not.
#[test]
fn a_kept_feature_is_never_another_contexts() {
    let repository = FeatureRepository::new();
    repository.change_context("city=bangkok", Default::default());
    repository.set_features(vec![typed(&named("1", "always-wonder", 1))], Source::FeatureHub);
    repository.change_context("city=isaan", Default::default());
    repository.set_features(vec![typed(&named("1", "keep-silent", 1))], Source::Store("juad"));
    let features = repository.view_for("city=isaan").unwrap();
    assert_eq!(features.keys().collect::<Vec<_>>(), ["keep-silent"]);
}

#[tokio::test]
async fn a_rename_that_is_refused_does_not_free_its_old_key() {
    // the store has not heard of the newest "orm", so "ling" cannot take its key, and nor can "uni" take ling's
    let start = json!([named("1", "ling", 3), named("2", "orm", 9), named("3", "uni", 1)]);
    let given = [named("1", "orm", 4), named("3", "ling", 2)];
    for set in [[&given[0], &given[1]], [&given[1], &given[0]]] {
        let provider = holding(start.clone()).await;
        let set: Vec<_> = set.into_iter().map(typed).collect();
        provider.repository().set_features(set, Source::Store("juad"));
        assert_eq!(held(provider.repository()), pairs(&[("ling", "1"), ("orm", "2"), ("uni", "3")]));
    }
}

/// FeatureHub's set holds a renamed feature at a newer version than the store's copy: what the store has under the new
/// key is from before the rename too (`out_of_date_store.key_in_use`).
#[test]
fn a_renamed_feature_keeps_its_key_when_the_stores_copy_is_older() {
    let current = named("1", "always-wonder", 2);
    let stale = named("1", "keep-silent", 1);
    for version in [1, 5] {
        let deleted = named("2", "always-wonder", version);
        for set in [[&stale, &deleted], [&deleted, &stale]] {
            let repository = FeatureRepository::new();
            repository.set_features(vec![typed(&current)], Source::FeatureHub);
            repository.set_features(set.into_iter().map(typed).collect(), Source::Store("juad-store"));
            assert_eq!(repository.features(), [Arc::new(typed(&current))], "version {version}");
        }
    }
}

/// A store's set has a key twice, once from before a rename (`out_of_date_store.key_held_twice`).
#[test]
fn an_out_of_date_copy_does_not_hide_the_feature_that_has_its_key_now() {
    let newer = named("1", "orm", 2);
    let stale = named("2", "orm", 1);
    for set in [[&newer, &stale], [&stale, &newer]] {
        let repository = FeatureRepository::new();
        let current = [named("1", "orm", 1), named("2", "kwong", 1)];
        repository.set_features(current.iter().map(typed).collect(), Source::FeatureHub);
        repository.set_features(set.into_iter().map(typed).collect(), Source::Store("juad-store"));
        let mut features = repository.features();
        features.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(features, [Arc::new(typed(&current[1])), Arc::new(typed(&newer))]);
    }
}

/// Every set that a store can have of the features held, none of it newer (conformance `renamed-feature-store`).
#[test]
fn no_set_of_old_copies_changes_what_is_held() {
    const KEYS: [&str; 4] = ["ling", "orm", "tofu", "uni"];
    const ORDERS: [[usize; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];
    let mut wrong = Vec::new();
    for held_at in [[1, 1, 1], [2, 2, 2], [1, 2, 3]] {
        let current: Vec<_> =
            (0..3).map(|n| typed(&named(&n.to_string(), KEYS[n], held_at[n] as i64))).collect();
        let repository = FeatureRepository::new();
        repository.set_features(current, Source::FeatureHub);
        let before = repository.view();
        let told = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = told.clone();
        let _subscription = repository.subscribe(move |event| {
            if matches!(event, RepositoryEvent::FeaturesChanged { .. } | RepositoryEvent::Readiness(_)) {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
        for keys in 0..64 {
            for versions in 0..27 {
                let key = |n: usize| KEYS[keys / 4usize.pow(n as u32) % 4];
                let version = |n: usize| versions / 3usize.pow(n as u32) % 3 + 1;
                if (0..3).any(|n| version(n) > held_at[n]) {
                    continue;
                }
                for order in ORDERS {
                    let copy = |n: usize| typed(&named(&n.to_string(), key(n), version(n) as i64));
                    let set: Vec<_> = order.into_iter().map(copy).collect();
                    let what = format!(
                        "{:?}",
                        set.iter().map(|f| (f.id.clone(), f.key.clone(), f.version)).collect::<Vec<_>>()
                    );
                    repository.set_features(set, Source::Store("juad-store"));
                    if repository.view() != before {
                        wrong.push(what);
                        repository.set_features(
                            before.values().map(|f| (**f).clone()).collect(),
                            Source::FeatureHub,
                        );
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "held at {held_at:?}: {} wrong, such as {:?}", wrong.len(), &wrong[..1]);
        assert_eq!(told.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}

/// The other feature that a store has under a renamed one's key is ignored, but is still there: its own copy is kept
/// (`out_of_date_store.key_in_use`).
#[test]
fn a_feature_that_is_ignored_for_its_key_keeps_the_copy_held() {
    let current = [named("ling", "chago", 2), named("orm", "juad", 1)];
    for key in ["uni", "tofu"] {
        for version in [1, 2, 7] {
            let (ling, orm) = (named("ling", key, 1), named("orm", "chago", version));
            for set in [[&ling, &orm], [&orm, &ling]] {
                let repository = FeatureRepository::new();
                repository.set_features(current.iter().map(typed).collect(), Source::FeatureHub);
                repository.set_features(set.into_iter().map(typed).collect(), Source::Store("fwend-store"));
                let mut features = repository.features();
                features.sort_by(|a, b| a.key.cmp(&b.key));
                assert_eq!(features, current.iter().map(typed).map(Arc::new).collect::<Vec<_>>(), "{set:?}");
            }
        }
    }
}

/// With nothing to show which is out of date, the last in a store's array is taken (`update_rule_other_feature`).
#[test]
fn the_last_of_two_with_one_key_is_taken_from_a_store() {
    for (first, last) in [(1, 1), (5, 1), (1, 5)] {
        let repository = FeatureRepository::new();
        let last = named("orm", "chago", last);
        let set = [named("ling", "chago", first), last.clone()];
        repository.set_features(set.iter().map(typed).collect(), Source::Store("fwend-store"));
        assert_eq!(repository.features(), [Arc::new(typed(&last))]);
    }
}

/// A store can have several others under the renamed feature's key: each is ignored, and each keeps the copy held.
#[test]
fn several_features_under_a_kept_key_all_keep_the_copies_held() {
    let current = [named("ling", "chago", 2), named("orm", "juad", 1), named("fiona", "uni", 1)];
    for version in [2, 1] {
        let set = [named("ling", "tofu", 1), named("orm", "chago", 2), named("fiona", "chago", version)];
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let repository = FeatureRepository::new();
            repository.set_features(current.iter().map(typed).collect(), Source::FeatureHub);
            let before = repository.view();
            repository.set_features(order.map(|n| typed(&set[n])).to_vec(), Source::Store("fwend-store"));
            assert_eq!(repository.view(), before, "version {version}, {order:?}");
        }
    }
}
