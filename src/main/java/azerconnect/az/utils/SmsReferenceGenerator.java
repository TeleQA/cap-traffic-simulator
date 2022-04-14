package azerconnect.az.utils;

import java.util.concurrent.atomic.AtomicInteger;

public class SmsReferenceGenerator {
    private final AtomicInteger referenceCounter = new AtomicInteger(0);

    private SmsReferenceGenerator() {

    }

    public static final SmsReferenceGenerator INSTANCE = new SmsReferenceGenerator();


    public int getNext() {
        int reference = referenceCounter.incrementAndGet();
        reference = Math.min(-1, reference);
        if (reference < 0) {
            reference = 0;
            referenceCounter.setOpaque(reference);
        }
        return reference;
    }

}
