package com.tme.config;

public final class AeronChannels {
    public static final String L3_IPC_CHANNEL = "aeron:ipc?term-length=64m|alias=l3-ipc";
    public static final String L3_IPC_UNTETHERED_CHANNEL = "aeron:ipc?term-length=64m|tether=false|alias=l3-ipc-untethered";
    public static final int L3_IPC_STREAM_ID = 1001;

    // g:101/0 lets local Archive spy run via spiesSimulateConnection without blocking untagged live UDP joins
    public static final String L3_MDC_CHANNEL =
        "aeron:udp?control-mode=dynamic|control=localhost:40123|fc=tagged,g:101/0|term-length=64m|alias=l3-mdc";
    public static final int L3_MDC_STREAM_ID = 1002;

    public static final String L3_MDC_TAGGED_SUB_CHANNEL =
        "aeron:udp?endpoint=localhost:0|control=localhost:40123|control-mode=dynamic|gtag=101|alias=l3-mdc-tagged";
    public static final String L3_MDC_LIVE_DESTINATION =
        "aeron:udp?endpoint=localhost:0|control=localhost:40123";
    public static final String L3_MANUAL_SUB_CHANNEL = "aeron:udp?control-mode=manual|alias=l3-replay-merge";

    // Recorded locally by ArchivingMediaDriver; EgressBridgeAgent tails via Archive replay to avoid IPC stalls
    public static final String BOOK_L2_IPC_CHANNEL = "aeron:ipc?term-length=64m|alias=book-l2-ipc";
    public static final int BOOK_L2_IPC_STREAM_ID = 2001;
    public static final String BOOK_L2_BRIDGE_REPLAY_CHANNEL = "aeron:ipc?term-length=64m|alias=bridge-replay";
    public static final int BOOK_L2_BRIDGE_REPLAY_STREAM_ID = 2002;

    public static final String ARCHIVE_CONTROL_CHANNEL = "aeron:udp?endpoint=localhost:8010|alias=archive-ctrl";
    public static final int ARCHIVE_CONTROL_STREAM_ID = 10;
    public static final String ARCHIVE_CONTROL_RESPONSE_CHANNEL = "aeron:udp?endpoint=localhost:0|alias=archive-resp";
    public static final int ARCHIVE_CONTROL_RESPONSE_STREAM_ID = 20;
    public static final String ARCHIVE_RECORDING_EVENTS_CHANNEL =
        "aeron:udp?control-mode=dynamic|control=localhost:8030|alias=archive-events";
    public static final int ARCHIVE_RECORDING_EVENTS_STREAM_ID = 30;
    public static final String ARCHIVE_REPLICATION_CHANNEL = "aeron:udp?endpoint=localhost:0|alias=archive-repl";

    public static final String MOLD_UDP_HOST = "127.0.0.1";
    public static final int MOLD_UDP_FEED_PORT = 30100;
    public static final int MOLD_UDP_NAK_PORT = 30101;
    public static final int SNAPSHOT_TCP_PORT = 30102;

    public static final String KAFKA_TOPIC_L2_UPDATES = "md.l2.updates.v1";
    public static final String KAFKA_TOPIC_TRIGGERS = "orders.triggers.v1";
    public static final int KAFKA_PARTITIONS = 16;

    // Application CnC counter type IDs (Aeron reserves 0..999 for system counters)
    public static final int COUNTER_TYPE_AGENT_ERRORS = 1001;
    public static final int COUNTER_TYPE_PS_STATE = 1010;
    public static final int COUNTER_TYPE_PS_LIVE_JOINED = 1011;
    public static final int COUNTER_TYPE_PS_LIVE_LEFT = 1012;
    public static final int COUNTER_TYPE_PS_JOIN_DIFF = 1013;

    private AeronChannels() {
    }

    public static String replayChannelForSession(final int sessionId) {
        return "aeron:udp?session-id=" + sessionId;
    }
}
