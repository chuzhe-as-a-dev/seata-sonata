package io.seata.rm.datasource.xa;

public class SonataPgDummyWriteException extends Exception {

    public SonataPgDummyWriteException(String msg, Exception e) {
        super(msg, e);
    }
}
