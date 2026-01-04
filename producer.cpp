#include <iostream>
#include <string>
#include <librdkafka/rdkafkacpp.h>

using namespace std;

int main() {
    string errstr;

    // Create configuration
    RdKafka::Conf* conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);
    conf->set("bootstrap.servers", "localhost:9092", errstr);

    // Create producer
    RdKafka::Producer* producer = RdKafka::Producer::create(conf, errstr);

    if (!producer) {
        cerr << "Producer creation failed: " << errstr << endl;
        return 1;
    }

    string topic = "orders";
    string message;

    cout << "Enter message: " << endl;


    // Send message
    while (true) {
        getline(cin, message);

        if (message.empty()) continue;

        RdKafka::ErrorCode resp = producer->produce(
            topic,
            RdKafka::Topic::PARTITION_UA,
            RdKafka::Producer::RK_MSG_COPY,
            (void*)message.c_str(),
            message.size(),
            nullptr,
            0,
            0,
            nullptr
    );

        if (resp != RdKafka::ERR_NO_ERROR) {
            cerr << "Produce failed: "
                    << RdKafka::err2str(resp) << endl;
        } else {
            cout << "Sent: " << message << endl;
        }

        // Ensure delivery
        producer->poll(0);
    }
    
    producer->flush(3000);

    delete producer;
    delete conf;
    return 0;
}
