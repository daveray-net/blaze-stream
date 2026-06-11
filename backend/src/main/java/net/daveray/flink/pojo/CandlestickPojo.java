package net.daveray.flink.pojo;

import java.io.Serializable;

/**
 * Standard data carrier model representing raw and aggregated candlestick entries.
 */
public class CandlestickPojo implements Serializable {
    private static final long serialVersionUID = 1L;

    public String date;
    public String high;
    public String low;
    public String open;
    public String close;
    public String volume;

    public CandlestickPojo() {}

    public CandlestickPojo(String date, String high, String low, String open, String close, String volume) {
        this.date = date;
        this.high = high;
        this.low = low;
        this.open = open;
        this.close = close;
        this.volume = volume;
    }
}
