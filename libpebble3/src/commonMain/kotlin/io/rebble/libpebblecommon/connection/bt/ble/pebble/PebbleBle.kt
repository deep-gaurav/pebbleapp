package io.rebble.libpebblecommon.connection.bt.ble.pebble

import co.touchlab.kermit.Logger
import io.rebble.libpebblecommon.BleConfigFlow
import io.rebble.libpebblecommon.connection.ConnectionFailureReason
import io.rebble.libpebblecommon.connection.PebbleBleIdentifier
import io.rebble.libpebblecommon.connection.PebbleConnectionResult
import io.rebble.libpebblecommon.connection.TransportConnector
import io.rebble.libpebblecommon.connection.bt.ble.pebble.LEConstants.TARGET_MTU
import io.rebble.libpebblecommon.connection.bt.ble.ppog.PPoG
import io.rebble.libpebblecommon.connection.bt.ble.ppog.PPoGPacketSender
import io.rebble.libpebblecommon.connection.bt.ble.ppog.PPoGStream
import io.rebble.libpebblecommon.connection.bt.ble.transport.BleScanner
import io.rebble.libpebblecommon.connection.bt.ble.transport.GattConnectionResult
import io.rebble.libpebblecommon.connection.bt.ble.transport.GattConnector
import io.rebble.libpebblecommon.connection.bt.ble.transport.GattServerManager
import io.rebble.libpebblecommon.di.ConnectionCoroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration.Companion.seconds

class PebbleBle(
    private val config: BleConfigFlow,
    private val identifier: PebbleBleIdentifier,
    private val scope: ConnectionCoroutineScope,
    private val gattConnector: GattConnector,
    private val ppog: PPoG,
    private val ppogPacketSender: PPoGPacketSender,
    private val pPoGStream: PPoGStream,
    private val connectionParams: ConnectionParams,
    private val mtuParam: Mtu,
    private val connectivity: ConnectivityWatcher,
    private val pairing: PebblePairing,
    private val gattServerManager: GattServerManager,
    private val batteryWatcher: BatteryWatcher,
    private val preConnectScanner: PreConnectScanner,
    private val pPoGReset: PPoGReset,
) : TransportConnector {
    private val logger = Logger.withTag("PebbleBle/${identifier.asString}")

    override suspend fun connect(lastError: ConnectionFailureReason?): PebbleConnectionResult {
        logger.d("PebbleBle.connect() starting - reversedPPoG=${config.value.reversedPPoG}, lastError=$lastError")

        logger.v("PebbleBle: step 1 - registering GATT server (if not reversedPPoG)")
        if (!config.value.reversedPPoG) {
            if (!gattServerManager.registerDevice(identifier, pPoGStream.inboundPPoGBytesChannel)) {
                logger.e("PebbleBle: failed to register GATT server")
                return PebbleConnectionResult.Failed(ConnectionFailureReason.RegisterGattServer)
            }
            logger.v("PebbleBle: GATT server registered")
        }

        if (lastError == ConnectionFailureReason.GattErrorUnknown147) {
            logger.v("PebbleBle: step 2 - pre-connect scan (due to previous GattErrorUnknown147)")
            preConnectScanner.scanBeforeConnect(identifier)
        }

        logger.v("PebbleBle: step 3 - establishing BLE connection")
        val result = gattConnector.connect()
        val device = when (result) {
            is GattConnectionResult.Failure -> {
                logger.e("PebbleBle: BLE connection failed: ${result.reason}")
                return PebbleConnectionResult.Failed(result.reason)
            }

            is GattConnectionResult.Success -> result.client
        }
        logger.v("PebbleBle: BLE connection established, discovering services...")

        logger.v("PebbleBle: step 4 - discovering GATT services")
        val services = device.discoverServices()
        logger.d("PebbleBle: discovered services = $services")

        logger.v("PebbleBle: step 5 - subscribing and configuring connection params")
        if (!connectionParams.subscribeAndConfigure(device)) {
            logger.w("PebbleBle: error setting up connection params (may be expected on older firmwares)")
        }
        logger.d("PebbleBle: done connectionParams setup")

        scope.launch {
            mtuParam.mtu.collect { newMtu ->
                logger.d("PebbleBle: MTU changed to $newMtu")
                ppog.updateMtu(newMtu)
            }
        }

        logger.v("PebbleBle: step 6 - negotiating MTU to $TARGET_MTU")
        val mtuResult = mtuParam.update(device, TARGET_MTU)
        if (mtuResult != PebbleConnectionResult.Success) {
            logger.e("PebbleBle: MTU negotiation failed: $mtuResult")
            return mtuResult
        }
        logger.d("PebbleBle: done MTU update")

        logger.v("PebbleBle: step 7 - subscribing to connectivity notifications")
        if (!connectivity.subscribe(device)) {
            logger.e("PebbleBle: failed to subscribe to connectivity")
            return PebbleConnectionResult.Failed(ConnectionFailureReason.SubscribeConnectivity)
        }
        logger.d("PebbleBle: subscribed to connectivity")

        logger.v("PebbleBle: step 8 - waiting for connectivity status update (timeout=${CONNECTIVITY_UPDATE_TIMEOUT})")
        val connectionStatus = withTimeoutOrNull(CONNECTIVITY_UPDATE_TIMEOUT) {
            connectivity.status.first()
        }
        if (connectionStatus == null) {
            logger.e("PebbleBle: failed to get connection status (timed out)")
            return PebbleConnectionResult.Failed(ConnectionFailureReason.ConnectionStatus)
        }
        logger.d("PebbleBle: connectionStatus = $connectionStatus")
        logger.v("PebbleBle: connectivity status - paired=${connectionStatus.paired}, encrypted=${connectionStatus.encrypted}")

        logger.v("PebbleBle: step 9 - subscribing to battery watcher")
        batteryWatcher.subscribe(device)

        val needToPair = if (connectionStatus.paired) {
            if (device.isBonded()) {
                logger.d("PebbleBle: already paired (both watch and phone agree)")
                false
            } else {
                logger.d("PebbleBle: watch thinks it is paired, phone does not")
                true
            }
        } else {
            if (device.isBonded()) {
                logger.d("PebbleBle: phone thinks it is paired, watch does not")
                true
            } else {
                logger.d("PebbleBle: needs pairing")
                true
            }
        }

        if (needToPair) {
            logger.v("PebbleBle: step 10 - initiating BLE pairing")
            val pairingResult =
                pairing.requestBlePairing(device, connectionStatus, connectivity.status, identifier)
            if (pairingResult != null) {
                logger.e("PebbleBle: pairing failed: $pairingResult")
                PebbleConnectionResult.Failed(pairingResult)
            }
        } else {
            logger.v("PebbleBle: step 10 - skipping pairing (already paired)")
        }

        if (ppogPacketSender is PpogClient) {
            logger.v("PebbleBle: step 11 - initializing PpogClient")
            ppogPacketSender.init(device)
        }

        logger.v("PebbleBle: step 12 - triggering PPoG reset if needed")
        val requestedPpogResetViaCharacteristic = pPoGReset.triggerPpogResetIfNeeded(device)
        logger.d { "PebbleBle: requestedPpogResetViaCharacteristic = $requestedPpogResetViaCharacteristic" }

        logger.v("PebbleBle: step 13 - starting PPoG.run() - THIS IS WHERE THE TIMEOUT OCCURS")
        ppog.run(requestedPpogResetViaCharacteristic)
        logger.v("PebbleBle: PPoG.run() returned (non-blocking, runs in coroutine)")
        return PebbleConnectionResult.Success
    }

    override suspend fun disconnect() {
        ppog.close()
        gattConnector.disconnect()
        gattServerManager.unregisterDevice(identifier)
    }

    override val disconnected = gattConnector.disconnected

    companion object {
        private val CONNECTIVITY_UPDATE_TIMEOUT = 10.seconds
    }
}

class PreConnectScanner(
    private val bleScanner: BleScanner,
    private val identifier: PebbleBleIdentifier,
) {
    private val logger = Logger.withTag("PreConnectScanner")

    suspend fun scanBeforeConnect(identifier: PebbleBleIdentifier) {
        logger.d { "scanBeforeConnect(): $identifier" }
        val scanResults = bleScanner.scan()
        val found = withTimeoutOrNull(SCAN_TIMEOUT_MS) {
            scanResults.first {
                it.identifier == identifier
            }
        }
        logger.d { "scanBeforeConnect: found = $found" }
    }

    companion object {
        private val SCAN_TIMEOUT_MS = 10.seconds
    }
}

expect val SERVER_META_RESPONSE: ByteArray