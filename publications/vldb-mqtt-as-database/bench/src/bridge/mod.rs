mod handler;
pub mod pg;
pub mod redis_store;
pub mod store;

use mqtt5::client::MqttClient;
use store::Store;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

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
        .subscribe("$DB/_health", move |msg| {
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
        .subscribe("$DB/_admin/constraint/+/add", move |msg| {
            let Some(response_topic) = msg.properties.response_topic.clone() else {
                return;
            };
            let parts: Vec<&str> = msg.topic.split('/').collect();
            if parts.len() != 5 {
                return;
            }
            let entity = parts[3].to_string();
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
        .subscribe("$DB/+/+", move |msg| {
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
        .subscribe("$DB/+/+/update", move |msg| {
            let Some(response_topic) = msg.properties.response_topic.clone() else {
                return;
            };
            let Some((entity, id)) = parse_entity_id(&msg.topic, 4, 3, "update") else {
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
        .subscribe("$DB/+/+/delete", move |msg| {
            let Some(response_topic) = msg.properties.response_topic.clone() else {
                return;
            };
            let Some((entity, id)) = parse_entity_id(&msg.topic, 4, 3, "delete") else {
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

fn parse_entity_id(
    topic: &str,
    expected_len: usize,
    suffix_idx: usize,
    suffix: &str,
) -> Option<(String, String)> {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() == expected_len && parts[0] == "$DB" && parts[suffix_idx] == suffix {
        Some((parts[1].to_string(), parts[2].to_string()))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{EntityRequest, entity_request};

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
