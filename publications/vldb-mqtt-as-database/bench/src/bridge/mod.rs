mod handler;
pub mod pg;
pub mod redis_store;
pub mod store;

use mqtt5::client::MqttClient;
use store::Store;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const HEALTH_FILTER: &str = "$DB/_health";
const CONSTRAINT_FILTER: &str = "$DB/_admin/constraint/+/add";
const ENTITY_FILTER: &str = "$DB/+/+";
const UPDATE_FILTER: &str = "$DB/+/+/update";
const DELETE_FILTER: &str = "$DB/+/+/delete";

pub async fn run(broker: &str, store: Store) -> Result<(), BoxError> {
    let client = MqttClient::new("baseline-bridge");
    client.connect(broker).await?;
    tracing::info!("Connected to MQTT broker at {broker}");

    subscribe_health(&client).await?;
    subscribe_constraint(&client, &store).await?;
    subscribe_entity_requests(&client, &store).await?;
    subscribe_update(&client, &store).await?;
    subscribe_delete(&client, &store).await?;

    tracing::info!("Bridge ready");

    tokio::signal::ctrl_c().await?;
    tracing::info!("Shutting down");
    if let Err(e) = client.disconnect().await {
        tracing::warn!(error = %e, "bridge disconnect failed");
    }
    Ok(())
}

async fn subscribe_health(client: &MqttClient) -> Result<(), BoxError> {
    let client_pub = client.clone();
    client
        .subscribe(HEALTH_FILTER, move |msg| {
            let Some(response_topic) = msg.properties.response_topic.clone() else {
                return;
            };
            let cd = msg.properties.correlation_data.clone();
            let c = client_pub.clone();
            tokio::spawn(async move {
                handler::handle_health(&c, &response_topic, &cd).await;
            });
        })
        .await?;
    Ok(())
}

async fn subscribe_constraint(client: &MqttClient, store: &Store) -> Result<(), BoxError> {
    let client_pub = client.clone();
    let store = store.clone();
    client
        .subscribe(CONSTRAINT_FILTER, move |msg| {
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
        .await?;
    Ok(())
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

async fn subscribe_entity_requests(client: &MqttClient, store: &Store) -> Result<(), BoxError> {
    let client_pub = client.clone();
    let store = store.clone();
    client
        .subscribe(ENTITY_FILTER, move |msg| {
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
                        handler::handle_create(&c, &s, &entity, &payload, &response_topic, &cd)
                            .await;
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
        .await?;
    Ok(())
}

async fn subscribe_update(client: &MqttClient, store: &Store) -> Result<(), BoxError> {
    let client_pub = client.clone();
    let store = store.clone();
    client
        .subscribe(UPDATE_FILTER, move |msg| {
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
        .await?;
    Ok(())
}

async fn subscribe_delete(client: &MqttClient, store: &Store) -> Result<(), BoxError> {
    let client_pub = client.clone();
    let store = store.clone();
    client
        .subscribe(DELETE_FILTER, move |msg| {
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
        .await?;
    Ok(())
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
    use super::{
        CONSTRAINT_FILTER, DELETE_FILTER, ENTITY_FILTER, EntityRequest, HEALTH_FILTER,
        UPDATE_FILTER, constraint_entity, entity_and_id, entity_request,
    };

    const FILTERS: [(&str, &str); 5] = [
        ("HEALTH_FILTER", HEALTH_FILTER),
        ("CONSTRAINT_FILTER", CONSTRAINT_FILTER),
        ("ENTITY_FILTER", ENTITY_FILTER),
        ("UPDATE_FILTER", UPDATE_FILTER),
        ("DELETE_FILTER", DELETE_FILTER),
    ];

    fn filters_overlap(first: &str, second: &str) -> bool {
        let mut first_levels = first.split('/');
        let mut second_levels = second.split('/');
        loop {
            match (first_levels.next(), second_levels.next()) {
                (Some("#"), _) | (_, Some("#")) | (None, None) => return true,
                (Some(a), Some(b)) if a == b || a == "+" || b == "+" => {}
                (None, Some(_)) | (Some(_), None) | (Some(_), Some(_)) => return false,
            }
        }
    }

    #[test]
    fn no_request_matches_two_bridge_subscriptions() {
        for (at, (first_name, first)) in FILTERS.iter().enumerate() {
            for (second_name, second) in &FILTERS[at + 1..] {
                assert!(
                    !filters_overlap(first, second),
                    "{first_name} ({first}) and {second_name} ({second}) overlap"
                );
            }
        }
        assert!(filters_overlap("$DB/+/create", "$DB/+/+"));
        assert!(filters_overlap("$DB/+/list", "$DB/users/+"));
        assert!(filters_overlap("$DB/#", "$DB/+/+"));
        assert!(filters_overlap("$DB/+/#", "$DB/+/+/update"));
        assert!(filters_overlap("#", "$DB/_health"));
        assert!(filters_overlap("$DB/+/+/#", "$DB/+/+"));
        assert!(!filters_overlap("$DB/+/+", "$DB/+/+/update"));
        assert!(!filters_overlap("$DB/+/+/update", "$DB/+/+/delete"));
    }

    #[test]
    fn every_subscription_uses_a_checked_filter() {
        let needle = concat!(".subscribe", "(");
        let source = include_str!("mod.rs");
        let calls: Vec<&str> = source
            .split(needle)
            .skip(1)
            .map(|call| call.split(',').next().unwrap_or_default().trim())
            .collect();
        assert_eq!(calls.len(), FILTERS.len(), "{calls:?}");
        for call in calls {
            assert!(
                FILTERS.iter().any(|(name, _)| *name == call),
                "subscription {call} is not in the overlap check"
            );
        }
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
