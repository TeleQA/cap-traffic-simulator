package azerconnect.az.simulator.utils;

import java.util.concurrent.atomic.AtomicInteger;

public class SmsReferenceGenerator {
    private final AtomicInteger referenceCounter = new AtomicInteger(0);

    private SmsReferenceGenerator() {
    }

    public static final SmsReferenceGenerator INSTANCE = new SmsReferenceGenerator();

    public int getNext() {
        return referenceCounter.incrementAndGet() & 0xFF;
    }
}
