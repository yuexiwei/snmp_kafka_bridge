import asyncio
from pysnmp.hlapi.v3arch.asyncio import *
from pysnmp.entity.engine import SnmpEngine
from pysnmp.proto.rfc1902 import OctetString

async def send_v2c_trap():
    print("Sending SNMPv2c Trap...")
    errorIndication, errorStatus, errorIndex, varBinds = await send_notification(
        SnmpEngine(),
        CommunityData('public', mpModel=1),
        await UdpTransportTarget.create(('127.0.0.1', 10162)),
        ContextData(),
        'trap',
        NotificationType(ObjectIdentity('1.3.6.1.6.3.1.1.5.2'))
    )

    if errorIndication:
        print(f"Error: {errorIndication}")
    else:
        print("Trap sent successfully.")

async def send_v3_trap():
    print("Sending SNMPv3 Trap (SHA/AES)...")
    # Use fixed EngineID to match receiver configuration
    engine_id = OctetString(hexValue='8000000001020304')
    snmp_engine = SnmpEngine(snmpEngineID=engine_id)
    
    errorIndication, errorStatus, errorIndex, varBinds = await send_notification(
        snmp_engine,
        UsmUserData('user1', 'authpass1', 'privpass1',
                    authProtocol=USM_AUTH_HMAC96_SHA,
                    privProtocol=USM_PRIV_CFB128_AES),
        await UdpTransportTarget.create(('127.0.0.1', 10162)),
        ContextData(),
        'trap',
        NotificationType(ObjectIdentity('1.3.6.1.6.3.1.1.5.2'))
    )

    if errorIndication:
        print(f"Error: {errorIndication}")
    else:
        print("Trap sent successfully.")

async def main():
    await send_v2c_trap()
    await send_v3_trap()

if __name__ == "__main__":
    asyncio.run(main())
