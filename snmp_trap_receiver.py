import asyncio
import logging
import yaml
import json
import os
import sys
from pysnmp.entity import engine, config
from pysnmp.proto.rfc1902 import OctetString
from pysnmp.carrier.asyncio.dgram import udp
from pysnmp.carrier.asyncio.dispatch import AsyncioDispatcher
from pysnmp.entity.rfc3413 import ntfrcv
from confluent_kafka import Producer
import socket

# Setup basic logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# from pysnmp import debug
# debug.set_logger(debug.Debug('all'))

class SnmpTrapReceiver:
    def __init__(self, config_path):
        self.config = self.load_config(config_path)
        self.kafka_producer = self.setup_kafka()
        # Use a fixed SnmpEngineID for consistency in tests if needed, 
        # but for receiving traps, we need to add users for the SENDER's engine ID.
        self.snmp_engine = engine.SnmpEngine()
        self.snmp_engine.register_transport_dispatcher(AsyncioDispatcher())

    def load_config(self, path):
        try:
            with open(path, 'r') as f:
                return yaml.safe_load(f)
        except Exception as e:
            logger.error(f"Failed to load config: {e}")
            sys.exit(1)

    def setup_kafka(self):
        conf = {
            'bootstrap.servers': self.config['kafka']['bootstrap_servers'],
            'client.id': socket.gethostname()
        }
        return Producer(conf)

    def kafka_delivery_report(self, err, msg):
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')

    def cb_fun(self, snmp_engine, state_reference, context_engine_id, context_name,
               var_binds, cb_ctx):
        transport_domain, transport_address = snmp_engine.message_dispatcher.get_transport_info(state_reference)
        logger.info(f"Received trap from {transport_address}")

        trap_data = {
            "source_ip": transport_address[0],
            "source_port": transport_address[1],
            "oid_values": []
        }

        for name, val in var_binds:
            oid = name.prettyPrint()
            value = val.prettyPrint()
            trap_data["oid_values"].append({"oid": oid, "value": value})
            logger.info(f'  {oid} = {value}')

        # Send to Kafka
        try:
            self.kafka_producer.produce(
                self.config['kafka']['topic'],
                key=str(trap_data['source_ip']),
                value=json.dumps(trap_data),
                callback=self.kafka_delivery_report
            )
            self.kafka_producer.poll(0)
        except Exception as e:
            logger.error(f"Failed to send to Kafka: {e}")

    def setup_snmp_v2c(self):
        for community in self.config.get('v2c', {}).get('communities', []):
            logger.info(f"Adding SNMPv2c community: {community}")
            config.add_v1_system(self.snmp_engine, community, community)

    def setup_snmp_v3(self):
        for user in self.config.get('v3', {}).get('users', []):
            username = user['username']
            auth_key = user.get('auth_key')
            priv_key = user.get('priv_key')
            
            # Map auth protocols
            auth_proto = config.USM_AUTH_HMAC96_MD5
            auth_proto_str = user.get('auth_protocol', 'MD5')
            if auth_proto_str == 'SHA':
                auth_proto = config.USM_AUTH_HMAC96_SHA
            elif auth_proto_str == 'SHA224':
                auth_proto = config.USM_AUTH_HMAC128_SHA224
            elif auth_proto_str == 'SHA256':
                auth_proto = config.USM_AUTH_HMAC192_SHA256
            elif auth_proto_str == 'SHA384':
                auth_proto = config.USM_AUTH_HMAC256_SHA384
            elif auth_proto_str == 'SHA512':
                auth_proto = config.USM_AUTH_HMAC384_SHA512

            # Map priv protocols
            priv_proto = config.USM_PRIV_NONE
            priv_proto_str = user.get('priv_protocol', 'NONE')
            if priv_proto_str == 'DES':
                priv_proto = config.USM_PRIV_CBC_DES
            elif priv_proto_str in ('AES', 'AES128'):
                priv_proto = config.USM_PRIV_CFB128_AES
            elif priv_proto_str == 'AES192':
                priv_proto = config.USM_PRIV_CFB192_AES
            elif priv_proto_str == 'AES256':
                priv_proto = config.USM_PRIV_CFB256_AES
            elif priv_proto_str == '3DES':
                priv_proto = config.USM_PRIV_CBC_3DES

            # For Traps, the receiver must have the user configured for the SENDER's engine ID.
            # We'll use a fixed one for testing: '8000000001020304'
            test_engine_id = OctetString(hexValue='8000000001020304')
            
            logger.info(f"Adding SNMPv3 user: {username} auth={auth_proto_str} priv={priv_proto_str}")
            config.add_v3_user(
                self.snmp_engine, username,
                auth_proto, auth_key,
                priv_proto, priv_key,
                securityEngineId=test_engine_id
            )
            # Also add for local engine ID just in case
            config.add_v3_user(
                self.snmp_engine, username,
                auth_proto, auth_key,
                priv_proto, priv_key
            )

    def run(self):
        # Setup transport
        listen_addr = self.config['snmp']['listen_address']
        listen_port = self.config['snmp']['listen_port']
        
        config.add_transport(
            self.snmp_engine,
            udp.DOMAIN_NAME,
            udp.UdpTransport().open_server_mode((listen_addr, listen_port))
        )

        self.setup_snmp_v2c()
        self.setup_snmp_v3()

        # Register callback
        ntfrcv.NotificationReceiver(self.snmp_engine, self.cb_fun)

        logger.info(f"SNMP Trap Receiver listening on {listen_addr}:{listen_port}")

        self.snmp_engine.transport_dispatcher.job_started(1)

        try:
            self.snmp_engine.transport_dispatcher.run_dispatcher()
        except KeyboardInterrupt:
            logger.info("Stopping...")
        finally:
            self.snmp_engine.transport_dispatcher.close_dispatcher()
            self.kafka_producer.flush()

import argparse

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='SNMP Trap to Kafka Bridge')
    parser.add_argument('--config', type=str, default='config.yaml', help='Path to config.yaml')
    args = parser.parse_args()

    receiver = SnmpTrapReceiver(args.config)
    receiver.run()
