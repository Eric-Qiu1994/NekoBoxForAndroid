package io.nekohasekai.sagernet.bg.proto

import android.os.SystemClock
import io.nekohasekai.sagernet.aidl.SpeedDisplayData
import io.nekohasekai.sagernet.aidl.TrafficData
import io.nekohasekai.sagernet.bg.BaseService
import io.nekohasekai.sagernet.bg.SagerConnection
import io.nekohasekai.sagernet.database.DataStore
import io.nekohasekai.sagernet.database.ProfileManager
import io.nekohasekai.sagernet.fmt.TAG_BYPASS
import io.nekohasekai.sagernet.fmt.TAG_PROXY
import io.nekohasekai.sagernet.ktx.Logs
import io.nekohasekai.sagernet.ktx.runOnDefaultDispatcher
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

class TrafficLooper
    (
    val data: BaseService.Data, private val sc: CoroutineScope
) {

    private var job: Job? = null
    private var trafficUpdater: TrafficUpdater? = null
    private var initialized = false
    private val statsMutex = Mutex()
    private val idMap = mutableMapOf<Long, TrafficUpdater.TrafficLooperData>() // id to 1 data
    private val tagMap = mutableMapOf<String, TrafficUpdater.TrafficLooperData>() // tag to 1 data
    private val itemBypass = TrafficUpdater.TrafficLooperData(tag = TAG_BYPASS)

    fun initStats(proxy: ProxyInstance) {
        if (initialized || !proxy.isInitialized()) return
        if (DataStore.speedInterval <= 0 && !DataStore.profileTrafficStatistics) return

        val now = SystemClock.elapsedRealtime()
        idMap.clear()
        tagMap.clear()
        selectorNowId = -114514L
        selectorNowFakeTag = ""

        itemBypass.apply {
            tag = TAG_BYPASS
            tx = 0L
            rx = 0L
            txBase = 0L
            rxBase = 0L
            txRate = 0L
            rxRate = 0L
            lastUpdate = now
            ignore = false
        }
        idMap[-1L] = itemBypass

        val tags = hashSetOf(TAG_PROXY, TAG_BYPASS)
        proxy.config.trafficMap.forEach { (tag, ents) ->
            tags.add(tag)
            for (ent in ents) {
                val item = TrafficUpdater.TrafficLooperData(
                    tag = tag,
                    rx = ent.rx,
                    tx = ent.tx,
                    rxBase = ent.rx,
                    txBase = ent.tx,
                    lastUpdate = now,
                    ignore = proxy.config.selectorGroupId >= 0L,
                )
                idMap[ent.id] = item
                tagMap[tag] = item
                Logs.d("traffic count $tag to ${ent.id}")
            }
        }
        if (proxy.config.selectorGroupId >= 0L) {
            selectMain(proxy.config.mainEntId)
        }

        trafficUpdater = TrafficUpdater(
            box = proxy.box, items = idMap.values.toList()
        )
        proxy.box.setV2rayStats(tags.joinToString("\n"))
        initialized = true
    }

    suspend fun persistStats(broadcast: Boolean = true) {
        if (!DataStore.profileTrafficStatistics || !initialized) return
        val traffic = mutableMapOf<Long, TrafficData>()
        statsMutex.withLock {
            data.proxy?.config?.trafficMap?.forEach { (_, ents) ->
                for (ent in ents) {
                    val item = idMap[ent.id] ?: continue
                    if (ent.rx != item.rx || ent.tx != item.tx) {
                        ent.rx = item.rx
                        ent.tx = item.tx
                        ProfileManager.updateProfile(ent) // update DB
                    }
                    traffic[ent.id] = TrafficData(
                        id = ent.id,
                        rx = ent.rx,
                        tx = ent.tx,
                    )
                }
            }
        }
        if (broadcast && traffic.isNotEmpty()) {
            data.binder.broadcast { b ->
                for (t in traffic) {
                    b.cbTrafficUpdate(t.value)
                }
            }
        }
    }

    suspend fun stop() {
        job?.cancelAndJoin()
        job = null
        // final query while box is still open
        if (initialized) {
            runCatching { trafficUpdater?.updateAll() }
        }
        persistStats(broadcast = true)
        Logs.d("finally traffic post done")
    }

    fun start() {
        job = sc.launch { loop() }
    }

    var selectorNowId = -114514L
    var selectorNowFakeTag = ""

    fun selectMain(id: Long) {
        if (id == selectorNowId) return
        Logs.d("select traffic count $TAG_PROXY to $id, old id is $selectorNowId")
        val oldData = idMap[selectorNowId]
        val newData = idMap[id] ?: return
        // flush remaining TAG_PROXY traffic to oldData before swapping tags
        if (oldData != null) {
            trafficUpdater?.let { updater ->
                runCatching { updater.updateOne(oldData) }
            }
            oldData.apply {
                tag = selectorNowFakeTag
                rxRate = 0L
                txRate = 0L
                ignore = true
                // post traffic when switch
                if (DataStore.profileTrafficStatistics) {
                    data.proxy?.config?.trafficMap?.get(tag)?.firstOrNull()?.let {
                        it.rx = rx
                        it.tx = tx
                        runOnDefaultDispatcher {
                            ProfileManager.updateProfile(it) // update DB
                        }
                    }
                }
            }
        }
        selectorNowFakeTag = newData.tag
        selectorNowId = id
        newData.apply {
            tag = TAG_PROXY
            lastUpdate = SystemClock.elapsedRealtime()
            rxRate = 0L
            txRate = 0L
            ignore = false
        }
    }

    private suspend fun loop() {
        val delayMs = DataStore.speedInterval.toLong()
        val showDirectSpeed = DataStore.showDirectSpeed
        val profileTrafficStatistics = DataStore.profileTrafficStatistics
        if (delayMs <= 0L) return

        var proxy: ProxyInstance?
        var lastPersist = SystemClock.elapsedRealtime()
        val persistIntervalMs = 30_000L

        while (sc.isActive) {
            proxy = data.proxy
            if (proxy == null) {
                delay(delayMs)
                continue
            }

            if (!initialized) {
                if (!proxy.isInitialized()) {
                    delay(delayMs)
                    continue
                }
                initStats(proxy)
            }

            trafficUpdater?.updateAll()
            if (!sc.isActive) return

            // add all non-bypass to "main"
            var mainTxRate = 0L
            var mainRxRate = 0L
            var mainTx = 0L
            var mainRx = 0L
            idMap.forEach { (id, it) ->
                if (id < 0L) return@forEach
                if (!it.ignore) {
                    mainTxRate += it.txRate
                    mainRxRate += it.rxRate
                }
                mainTx += it.tx - it.txBase
                mainRx += it.rx - it.rxBase
            }

            // speed
            val speed = SpeedDisplayData(
                mainTxRate,
                mainRxRate,
                if (showDirectSpeed) itemBypass.txRate else 0L,
                if (showDirectSpeed) itemBypass.rxRate else 0L,
                mainTx,
                mainRx
            )

            // broadcast (MainActivity)
            if (data.state == BaseService.State.Connected
                && data.binder.callbackIdMap.containsValue(SagerConnection.CONNECTION_ID_MAIN_ACTIVITY_FOREGROUND)
            ) {
                data.binder.broadcast { b ->
                    if (data.binder.callbackIdMap[b] == SagerConnection.CONNECTION_ID_MAIN_ACTIVITY_FOREGROUND) {
                        b.cbSpeedUpdate(speed)
                        if (profileTrafficStatistics) {
                            idMap.forEach { (id, item) ->
                                if (id < 0L) return@forEach
                                b.cbTrafficUpdate(
                                    TrafficData(id = id, rx = item.rx, tx = item.tx) // display
                                )
                            }
                        }
                    }
                }
            }

            // ServiceNotification
            data.notification?.apply {
                if (listenPostSpeed) postNotificationSpeedUpdate(speed)
            }

            // periodic DB persist to survive process kills
            val now = SystemClock.elapsedRealtime()
            if (profileTrafficStatistics && now - lastPersist >= persistIntervalMs) {
                lastPersist = now
                persistStats(broadcast = false)
            }

            delay(delayMs)
        }
    }
}
