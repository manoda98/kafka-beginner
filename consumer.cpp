#include <iostream>
#include <string>
#include <vector>
#include <librdkafka/rdkafkacpp.h>

using namespace std;

int main() {
    string errstr;

    // Create configuration
    RdKafka::Conf* conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);

    conf->set("bootstrap.servers", "localhost:9092", errstr);
    conf->set("group.id", "matching-engine", errstr);
    conf->set("auto.offset.reset", "earliest", errstr);

    // Create consumer
    RdKafka::KafkaConsumer* consumer =
        RdKafka::KafkaConsumer::create(conf, errstr);

    if (!consumer) {
        cerr << "Consumer creation failed: " << errstr << endl;
        return 1;
    }

    // 3. Assign specific partition and offset
    vector<RdKafka::TopicPartition*> partitions;
    // Hardcoded: topic = "orders", partition = 0, offset = 5
    partitions.push_back(RdKafka::TopicPartition::create("orders", 0, 5));

    consumer->assign(partitions);

    cout << "Consumer starting from hardcoded offset...\n";

    // Subscribe to topic
    // vector<string> topics = {"orders"};
    // consumer->subscribe(topics);

    // cout << "Waiting for messages...\n";

    // Read loop
    while (true) {
        RdKafka::Message* msg = consumer->consume(1000);

        if (msg->err() == RdKafka::ERR_NO_ERROR) {
           cout << "offset : " << msg->offset() << " message: " << string((char*)msg->payload(), msg->len()) << endl;
                
        }

        delete msg; 
    }

    consumer->close();
    delete consumer;
    delete conf;
    return 0;
}
