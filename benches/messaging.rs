use criterion::{criterion_group, criterion_main, Criterion, BenchmarkId};
use fmus_p2p::messaging::{Message, MessageOptions, PubSub, Topic};
use fmus_p2p::routing::PeerId;

fn bench_pubsub_publish(c: &mut Criterion) {
    let mut group = c.benchmark_group("pubsub_publish");

    // Create a pubsub system
    let node_id = PeerId::random();
    let pubsub = PubSub::new(node_id.clone());

    // Create subscribers
    let mut subscribers = Vec::new();
    for _ in 0..100 {
        let peer_id = PeerId::random();
        subscribers.push(peer_id);
    }

    // Create a topic
    let topic = Topic::new("test/topic").unwrap();

    // Add subscribers
    for peer_id in &subscribers {
        pubsub.subscribe(&topic, peer_id.clone()).unwrap();
    }

    // Benchmark with different payload sizes
    for size in [10, 100, 1000, 10000].iter() {
        let payload = vec![0u8; *size];

        group.bench_with_input(BenchmarkId::from_parameter(size), size, |b, _| {
            b.iter(|| {
                pubsub.publish(&topic, payload.clone(), MessageOptions::default()).unwrap();
            });
        });
    }

    group.finish();
}

fn bench_message_creation(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_creation");

    let source = PeerId::random();
    let dest = PeerId::random();
    let options = MessageOptions::default();

    // Benchmark with different payload sizes
    for size in [10, 100, 1000, 10000].iter() {
        let payload = vec![0u8; *size];

        group.bench_with_input(BenchmarkId::from_parameter(size), size, |b, _| {
            b.iter(|| {
                Message::new_direct(source.clone(), dest.clone(), payload.clone(), options.clone());
            });
        });
    }

    group.finish();
}

fn bench_message_serialization(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_serialization");

    let source = PeerId::random();
    let dest = PeerId::random();
    let options = MessageOptions::default();

    // Benchmark with different payload sizes
    for size in [10, 100, 1000, 10000].iter() {
        let payload = vec![0u8; *size];
        let message = Message::new_direct(source.clone(), dest.clone(), payload, options.clone());

        group.bench_with_input(BenchmarkId::from_parameter(size), size, |b, _| {
            b.iter(|| {
                bincode::serialize(&message).unwrap();
            });
        });
    }

    group.finish();
}

fn bench_message_deserialization(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_deserialization");

    let source = PeerId::random();
    let dest = PeerId::random();
    let options = MessageOptions::default();

    // Benchmark with different payload sizes
    for size in [10, 100, 1000, 10000].iter() {
        let payload = vec![0u8; *size];
        let message = Message::new_direct(source.clone(), dest.clone(), payload, options.clone());
        let serialized = bincode::serialize(&message).unwrap();

        group.bench_with_input(BenchmarkId::from_parameter(size), size, |b, _| {
            b.iter(|| {
                bincode::deserialize::<Message>(&serialized).unwrap();
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_pubsub_publish,
    bench_message_creation,
    bench_message_serialization,
    bench_message_deserialization
);
criterion_main!(benches);
