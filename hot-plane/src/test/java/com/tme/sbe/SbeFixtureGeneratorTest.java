package com.tme.sbe;

import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SbeFixtureGeneratorTest {

    private static final Path FIXTURE_DIR = Path.of("../warm-plane/internal/codec/testdata");

    @Test
    void encodeAllSevenMessagesAndWriteGoldenFixtures() throws IOException {
        Files.createDirectories(FIXTURE_DIR);
        final UnsafeBuffer buf = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
        final MessageHeaderEncoder hdrEnc = new MessageHeaderEncoder();
        final MessageHeaderDecoder hdrDec = new MessageHeaderDecoder();

        // 1. AddOrder
        final AddOrderEncoder addEnc = new AddOrderEncoder();
        addEnc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .seqNum(100001L)
            .ingestTsNs(1700000000123456789L)
            .exchangeTsNs(1700000000123400000L)
            .orderId(9000000001L)
            .priceTicks(1000500L)
            .qty(250L)
            .symbolId(42L)
            .side(Side.BID);
        final int addLen = MessageHeaderEncoder.ENCODED_LENGTH + addEnc.encodedLength();
        writeFixture("add_order.bin", buf, addLen);

        final AddOrderDecoder addDec = new AddOrderDecoder();
        hdrDec.wrap(buf, 0);
        addDec.wrapAndApplyHeader(buf, 0, hdrDec);
        assertEquals(100001L, addDec.seqNum());
        assertEquals(Side.BID, addDec.side());

        // 2. ModifyOrder
        final ModifyOrderEncoder modEnc = new ModifyOrderEncoder();
        modEnc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .seqNum(100002L)
            .ingestTsNs(1700000000223456789L)
            .exchangeTsNs(1700000000223400000L)
            .orderId(9000000001L)
            .newPriceTicks(1001000L)
            .newQty(300L)
            .symbolId(42L);
        writeFixture("modify_order.bin", buf, MessageHeaderEncoder.ENCODED_LENGTH + modEnc.encodedLength());

        // 3. CancelOrder
        final CancelOrderEncoder cxlEnc = new CancelOrderEncoder();
        cxlEnc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .seqNum(100003L)
            .ingestTsNs(1700000000323456789L)
            .exchangeTsNs(1700000000323400000L)
            .orderId(9000000001L)
            .cancelQty(50L)
            .symbolId(42L);
        writeFixture("cancel_order.bin", buf, MessageHeaderEncoder.ENCODED_LENGTH + cxlEnc.encodedLength());

        // 4. ExecuteOrder
        final ExecuteOrderEncoder exeEnc = new ExecuteOrderEncoder();
        exeEnc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .seqNum(100004L)
            .ingestTsNs(1700000000423456789L)
            .exchangeTsNs(1700000000423400000L)
            .orderId(9000000001L)
            .execPriceTicks(1001000L)
            .execQty(100L)
            .matchId(7770001L)
            .symbolId(42L);
        writeFixture("execute_order.bin", buf, MessageHeaderEncoder.ENCODED_LENGTH + exeEnc.encodedLength());

        // 5. TopOfBookL1
        final TopOfBookL1Encoder l1Enc = new TopOfBookL1Encoder();
        l1Enc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .bookSeqNum(500001L)
            .aeronPosition(1048576L)
            .ingestTsNs(1700000000500000000L)
            .publishTsNs(1700000000500001500L)
            .bestBidTicks(999900L)
            .bestBidQty(1200L)
            .bestAskTicks(1000100L)
            .bestAskQty(800L)
            .lastTradeTicks(1000000L)
            .lastTradeQty(100L)
            .rollingVol5m(250000L)
            .symbolId(7L);
        writeFixture("top_of_book_l1.bin", buf, MessageHeaderEncoder.ENCODED_LENGTH + l1Enc.encodedLength());

        // 6. BookUpdateL2 (with 2 bid levels + 2 ask levels)
        final BookUpdateL2Encoder l2Enc = new BookUpdateL2Encoder();
        l2Enc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .bookSeqNum(500002L)
            .aeronPosition(1048832L)
            .ingestTsNs(1700000000600000000L)
            .publishTsNs(1700000000600002000L)
            .lastTradeTicks(940000L)
            .rollingVol5m(310000L)
            .symbolId(7L)
            .flags((short) 3);
        final BookUpdateL2Encoder.BidsEncoder bids = l2Enc.bidsCount(2);
        bids.next().priceTicks(939900L).qty(500L).orderCount(4L);
        bids.next().priceTicks(939800L).qty(900L).orderCount(6L);
        final BookUpdateL2Encoder.AsksEncoder asks = l2Enc.asksCount(2);
        asks.next().priceTicks(940100L).qty(400L).orderCount(2L);
        asks.next().priceTicks(940200L).qty(750L).orderCount(5L);
        writeFixture("book_update_l2.bin", buf, MessageHeaderEncoder.ENCODED_LENGTH + l2Enc.encodedLength());

        final BookUpdateL2Decoder l2Dec = new BookUpdateL2Decoder();
        l2Dec.wrapAndApplyHeader(buf, 0, hdrDec);
        assertEquals(500002L, l2Dec.bookSeqNum());
        assertEquals(2, l2Dec.bids().count());

        // 7. TriggerEvent
        final TriggerEventEncoder trigEnc = new TriggerEventEncoder();
        trigEnc.wrapAndApplyHeader(buf, 0, hdrEnc)
            .triggerSeq(88001L)
            .orderId(555000999L)
            .ocoGroupId(44001L)
            .triggerPriceTicks(980000L)
            .limitPriceTicks(975000L)
            .qty(150L)
            .triggeredTsNs(1700000000700000000L)
            .sourceBookSeq(500002L)
            .symbolId(7L)
            .side(Side.ASK)
            .orderType(OrdType.STOP_LIMIT);
        writeFixture("trigger_event.bin", buf, MessageHeaderEncoder.ENCODED_LENGTH + trigEnc.encodedLength());
    }

    private static void writeFixture(final String name, final UnsafeBuffer buf, final int length) throws IOException {
        final byte[] bytes = new byte[length];
        buf.getBytes(0, bytes);
        Files.write(FIXTURE_DIR.resolve(name), bytes);
    }
}
