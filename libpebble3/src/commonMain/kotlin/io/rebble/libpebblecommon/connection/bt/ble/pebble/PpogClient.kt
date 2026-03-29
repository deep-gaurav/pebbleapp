package io.rebble.libpebblecommon.connection.bt.ble.pebble

import co.touchlab.kermit.Logger
import io.rebble.libpebblecommon.connection.bt.ble.pebble.LEConstants.UUIDs.PPOGATT_DEVICE_CHARACTERISTIC_READ
import io.rebble.libpebblecommon.connection.bt.ble.pebble.LEConstants.UUIDs.PPOGATT_DEVICE_CHARACTERISTIC_WRITE
import io.rebble.libpebblecommon.connection.bt.ble.pebble.LEConstants.UUIDs.PPOGATT_DEVICE_SERVICE_UUID_CLIENT
import io.rebble.libpebblecommon.connection.bt.ble.ppog.PPoGPacketSender
import io.rebble.libpebblecommon.connection.bt.ble.ppog.PPoGStream
import io.rebble.libpebblecommon.connection.bt.ble.transport.ConnectedGattClient
import io.rebble.libpebblecommon.connection.bt.ble.transport.GattWriteType
import io.rebble.libpebblecommon.di.ConnectionCoroutineScope
import kotlinx.coroutines.launch

class PpogClient(
    private val pPoGStream: PPoGStream,
    private val scope: ConnectionCoroutineScope,
) : PPoGPacketSender {
    private val logger = Logger.withTag("PpogClient")
    private lateinit var gattClient: ConnectedGattClient

    suspend fun init(client: ConnectedGattClient) {
        logger.v("PpogClient.init() starting - subscribing to PPoG characteristic")
        logger.v("PpogClient: serviceUuid=$PPOGATT_DEVICE_SERVICE_UUID_CLIENT, characteristicUuid=$PPOGATT_DEVICE_CHARACTERISTIC_READ")
        gattClient = client
        val flow = gattClient.subscribeToCharacteristic(
            serviceUuid = PPOGATT_DEVICE_SERVICE_UUID_CLIENT,
            characteristicUuid = PPOGATT_DEVICE_CHARACTERISTIC_READ,
        )
        if (flow == null) {
            logger.e("PpogClient.init() FAILED - error subscribing to reverse data characteristic (PPOGATT_DEVICE_CHARACTERISTIC_READ)")
            logger.e("PpogClient: This means the watch is NOT exposing the PPoG characteristic!")
            return
        }
        logger.v("PpogClient.init() SUCCESS - subscribed to PPoG characteristic, starting to collect inbound packets")
        scope.launch {
            flow.collect {
                logger.v("PpogClient: received ${it.size} bytes from watch")
                pPoGStream.inboundPPoGBytesChannel.send(it)
            }
        }
    }

    override suspend fun sendPacket(packet: ByteArray): Boolean {
        logger.v("PpogClient.sendPacket() - sending ${packet.size} bytes")
        val result = gattClient.writeCharacteristic(
            serviceUuid = PPOGATT_DEVICE_SERVICE_UUID_CLIENT,
            characteristicUuid = PPOGATT_DEVICE_CHARACTERISTIC_READ,
            value = packet,
            writeType = GattWriteType.NoResponse,
        )
        logger.v("PpogClient.sendPacket() - result=$result")
        return result
    }

    override fun wasRestoredWithSubscribedCentral(): Boolean = false
}