mod handler;
pub mod pg;
pub mod redis_store;
pub mod store;

use mqtt5::client::MqttClient;
use mqtt5::types::Message;
use store::Store;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type Handler = Box<dyn Fn(Message) + Send + Sync>;
type HandlerFactory = fn(&Bridge) -> Handler;

const HEALTH_FILTER: &str = "$DB/_health";
const CONSTRAINT_FILTER: &str = "$DB/_admin/constraint/+/add";
const ENTITY_FILTER: &str = "$DB/+/+";
const UPDATE_FILTER: &str = "$DB/+/+/update";
const DELETE_FILTER: &str = "$DB/+/+/delete";
const SUBSCRIPTIONS: [(&str, HandlerFactory); 5] = [
    (HEALTH_FILTER, health_handler),
    (CONSTRAINT_FILTER, constraint_handler),
    (ENTITY_FILTER, entity_handler),
    (UPDATE_FILTER, update_handler),
    (DELETE_FILTER, delete_handler),
];

struct Bridge {
    client: MqttClient,
    store: Store,
}

pub async fn run(broker: &str, store: Store) -> Result<(), BoxError> {
    let client = MqttClient::new("baseline-bridge");
    client.connect(broker).await?;
    tracing::info!("Connected to MQTT broker at {broker}");

    let bridge = Bridge {
        client: client.clone(),
        store,
    };
    for (filter, handler) in SUBSCRIPTIONS {
        client.subscribe(filter, handler(&bridge)).await?;
    }

    tracing::info!("Bridge ready");

    tokio::signal::ctrl_c().await?;
    tracing::info!("Shutting down");
    if let Err(e) = client.disconnect().await {
        tracing::warn!(error = %e, "bridge disconnect failed");
    }
    Ok(())
}

fn health_handler(bridge: &Bridge) -> Handler {
    let client_pub = bridge.client.clone();
    Box::new(move |msg| {
        let Some(response_topic) = msg.properties.response_topic.clone() else {
            return;
        };
        let cd = msg.properties.correlation_data.clone();
        let c = client_pub.clone();
        tokio::spawn(async move {
            handler::handle_health(&c, &response_topic, &cd).await;
        });
    })
}

fn constraint_handler(bridge: &Bridge) -> Handler {
    let client_pub = bridge.client.clone();
    let store = bridge.store.clone();
    Box::new(move |msg| {
        let Some(response_topic) = msg.properties.response_topic.clone() else {
            return;
        };
        let Some(entity) = constraint_entity(&msg.topic) else {
            return;
        };
        let payload = msg.payload.clone();
        let cd = msg.properties.correlation_data.clone();
        let c = client_pub.clone();
        let s = store.clone();
        tokio::spawn(async move {
            handler::handle_constraint(&c, &s, &entity, &payload, &response_topic, &cd).await;
        });
    })
}

enum EntityRequest {
    Create(String),
    List(String),
    Get(String, String),
}

fn entity_request(topic: &str) -> Option<EntityRequest> {
    let mut parts = topic.split('/');
    let (Some("$DB"), Some(entity), Some(last), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let entity = entity.to_string();
    Some(match last {
        "create" => EntityRequest::Create(entity),
        "list" => EntityRequest::List(entity),
        id => EntityRequest::Get(entity, id.to_string()),
    })
}

fn entity_handler(bridge: &Bridge) -> Handler {
    let client_pub = bridge.client.clone();
    let store = bridge.store.clone();
    Box::new(move |msg| {
        let Some(response_topic) = msg.properties.response_topic.clone() else {
            return;
        };
        let Some(request) = entity_request(&msg.topic) else {
            return;
        };
        let payload = msg.payload.clone();
        let cd = msg.properties.correlation_data.clone();
        let c = client_pub.clone();
        let s = store.clone();
        tokio::spawn(async move {
            match request {
                EntityRequest::Create(entity) => {
                    handler::handle_create(&c, &s, &entity, &payload, &response_topic, &cd).await;
                }
                EntityRequest::List(entity) => {
                    handler::handle_list(&c, &s, &entity, &payload, &response_topic, &cd).await;
                }
                EntityRequest::Get(entity, id) => {
                    handler::handle_get(&c, &s, &entity, &id, &response_topic, &cd).await;
                }
            }
        });
    })
}

fn update_handler(bridge: &Bridge) -> Handler {
    let client_pub = bridge.client.clone();
    let store = bridge.store.clone();
    Box::new(move |msg| {
        let Some(response_topic) = msg.properties.response_topic.clone() else {
            return;
        };
        let Some((entity, id)) = entity_and_id(&msg.topic, "update") else {
            return;
        };
        let payload = msg.payload.clone();
        let cd = msg.properties.correlation_data.clone();
        let c = client_pub.clone();
        let s = store.clone();
        tokio::spawn(async move {
            handler::handle_update(&c, &s, &entity, &id, &payload, &response_topic, &cd).await;
        });
    })
}

fn delete_handler(bridge: &Bridge) -> Handler {
    let client_pub = bridge.client.clone();
    let store = bridge.store.clone();
    Box::new(move |msg| {
        let Some(response_topic) = msg.properties.response_topic.clone() else {
            return;
        };
        let Some((entity, id)) = entity_and_id(&msg.topic, "delete") else {
            return;
        };
        let cd = msg.properties.correlation_data.clone();
        let c = client_pub.clone();
        let s = store.clone();
        tokio::spawn(async move {
            handler::handle_delete(&c, &s, &entity, &id, &response_topic, &cd).await;
        });
    })
}

fn entity_and_id(topic: &str, operation: &str) -> Option<(String, String)> {
    let mut parts = topic.split('/');
    match (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        (Some("$DB"), Some(entity), Some(id), Some(last), None) if last == operation => {
            Some((entity.to_string(), id.to_string()))
        }
        _ => None,
    }
}

fn constraint_entity(topic: &str) -> Option<String> {
    let mut parts = topic.split('/');
    match (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        (Some("$DB"), Some("_admin"), Some("constraint"), Some(entity), Some("add"), None) => {
            Some(entity.to_string())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{EntityRequest, SUBSCRIPTIONS, constraint_entity, entity_and_id, entity_request};

    fn levels_overlap(first: &str, second: &str, depth: usize) -> bool {
        let starts_system = |level: &str| depth == 0 && level.starts_with('$');
        match (first, second) {
            ("#" | "+", level) | (level, "#" | "+") => !starts_system(level),
            (a, b) => a == b,
        }
    }

    fn filters_overlap(first: &str, second: &str) -> bool {
        let mut first_levels = first.split('/');
        let mut second_levels = second.split('/');
        let mut depth = 0;
        loop {
            match (first_levels.next(), second_levels.next()) {
                (None | Some("#"), None) | (None, Some("#")) => return true,
                (Some("#"), Some(level)) | (Some(level), Some("#")) => {
                    return levels_overlap("#", level, depth);
                }
                (Some(a), Some(b)) if levels_overlap(a, b, depth) => depth += 1,
                (None | Some(_), Some(_)) | (Some(_), None) => return false,
            }
        }
    }

    #[test]
    fn no_request_matches_two_bridge_subscriptions() {
        for (at, (first, _)) in SUBSCRIPTIONS.iter().enumerate() {
            for (second, _) in &SUBSCRIPTIONS[at + 1..] {
                assert!(
                    !filters_overlap(first, second),
                    "{first} and {second} overlap"
                );
            }
        }
        assert!(filters_overlap("$DB/+/create", "$DB/+/+"));
        assert!(filters_overlap("$DB/+/list", "$DB/users/+"));
        assert!(filters_overlap("$DB/#", "$DB/+/+"));
        assert!(filters_overlap("$DB/+/#", "$DB/+/+/update"));
        assert!(filters_overlap("$DB/+/+/#", "$DB/+/+"));
        assert!(filters_overlap("#", "a/b"));
        assert!(!filters_overlap("#", "$DB/_health"));
        assert!(!filters_overlap("+/+", "$DB/x"));
        assert!(!filters_overlap("$DB/+/+", "$DB/+/+/update"));
        assert!(!filters_overlap("$DB/+/+/update", "$DB/+/+/delete"));
    }

    #[test]
    fn the_bridge_subscribes_only_through_its_filter_table() {
        let needle = concat!(".subscri", "be");
        let source = include_str!("mod.rs");
        assert_eq!(
            source.matches(needle).count(),
            1,
            "the bridge must subscribe only in the SUBSCRIPTIONS loop in run"
        );
    }

    #[test]
    fn update_delete_and_constraint_topics_are_parsed_exactly() {
        assert_eq!(
            entity_and_id("$DB/users/u1/update", "update"),
            Some(("users".to_string(), "u1".to_string()))
        );
        assert_eq!(entity_and_id("$DB/users/u1/delete", "update"), None);
        assert_eq!(entity_and_id("$DB/users/u1/update/x", "update"), None);
        assert_eq!(
            constraint_entity("$DB/_admin/constraint/users/add"),
            Some("users".to_string())
        );
        assert_eq!(constraint_entity("$DB/_admin/constraint/users/drop"), None);
    }

    #[test]
    fn each_entity_topic_maps_to_exactly_one_request() {
        assert!(matches!(
            entity_request("$DB/users/create"),
            Some(EntityRequest::Create(entity)) if entity == "users"
        ));
        assert!(matches!(
            entity_request("$DB/users/list"),
            Some(EntityRequest::List(entity)) if entity == "users"
        ));
        assert!(matches!(
            entity_request("$DB/users/u1"),
            Some(EntityRequest::Get(entity, id)) if entity == "users" && id == "u1"
        ));
        assert!(entity_request("$DB/users/u1/update").is_none());
        assert!(entity_request("$DB/_health").is_none());
        assert!(entity_request("other/users/u1").is_none());
    }
}
