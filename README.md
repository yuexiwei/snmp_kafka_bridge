# SNMP Trap to Kafka Bridge

A high-performance Python service that receives SNMP traps (v2c and v3) and forwards them asynchronously to a Kafka topic.

## Features

- **SNMPv2c Support**: Multiple community string support.
- **SNMPv3 Support**: Support for User-based Security Model (USM) including:
  - Authentication (MD5, SHA-1, SHA-2)
  - Privacy/Encryption (DES, AES, 3DES)
- **Kafka Integration**: Reliable, asynchronous trap forwarding using `confluent-kafka`.
- **JSON Formatting**: Traps are serialized to JSON with source IP and OID value mappings.
- **Configurable**: Fully managed via a simple YAML configuration file.

## Prerequisites

- Python 3.8+
- Access to a Kafka broker.

## Installation

1. Clone the repository:
   ```bash
   git clone <repository-url>
   cd snmp_kafka_bridge
   ```

2. Install the required dependencies:
   ```bash
   pip install -r requirements.txt
   pip install cryptography  # Required for SNMPv3 AES encryption
   ```

## Configuration

Edit `config.yaml` to configure your SNMP and Kafka settings:

```yaml
snmp:
  listen_address: "0.0.0.0"
  listen_port: 10162

v2c:
  communities:
    - "public"

v3:
  users:
    - username: "user1"
      auth_key: "authpass1"
      auth_protocol: "SHA"
      priv_key: "privpass1"
      priv_protocol: "AES"

kafka:
  bootstrap_servers: "localhost:9092"
  topic: "snmp_trap"
```

## Running the Service

Start the receiver using the following command:

```bash
python snmp_trap_receiver.py --config config.yaml
```

## Testing

You can use the included `send_trap.py` script to send test traps:

```bash
python send_trap.py
```

## License

MIT
