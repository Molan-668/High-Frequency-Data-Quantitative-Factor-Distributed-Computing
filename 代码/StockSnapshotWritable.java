import org.apache.hadoop.io.Writable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

// 股票快照数据类，实现 Hadoop 的 Writable 接口以进行序列化传输
// Represents a single snapshot of stock data, implementing Writable for Hadoop serialization
public class StockSnapshotWritable implements Writable, Cloneable {

    // 交易时间 (HHmmss 格式)
    // Trade time in HHmmss format
    private long tradeTime;

    // 买方 5 档价格
    // Bid prices for 5 levels
    private long[] bp = new long[5];

    // 买方 5 档数量
    // Bid volumes for 5 levels
    private long[] bv = new long[5];

    // 卖方 5 档价格
    // Ask prices for 5 levels
    private long[] ap = new long[5];

    // 卖方 5 档数量
    // Ask volumes for 5 levels
    private long[] av = new long[5];

    // 全市场买单总量
    // Total bid volume in the market
    private long tBidVol;

    // 全市场卖单总量
    // Total ask volume in the market
    private long tAskVol;

    // 无参构造函数，Hadoop 反射实例化时需要
    // No-arg constructor required by Hadoop
    public StockSnapshotWritable() {
    }

    // 序列化方法：将对象数据写入输出流
    // Serialization: write object fields to DataOutput stream
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(tradeTime); // 写入时间
        out.writeLong(tBidVol);   // 写入总买量
        out.writeLong(tAskVol);   // 写入总卖量

        // 循环写入 5 档的量价数据
        // Loop to write price/volume arrays
        for (int i = 0; i < 5; i++) {
            out.writeLong(bp[i]);
            out.writeLong(bv[i]);
            out.writeLong(ap[i]);
            out.writeLong(av[i]);
        }
    }

    // 反序列化方法：从输入流读取数据到对象
    // Deserialization: read fields from DataInput stream
    @Override
    public void readFields(DataInput in) throws IOException {
        tradeTime = in.readLong(); // 读取时间
        tBidVol = in.readLong();   // 读取总买量
        tAskVol = in.readLong();   // 读取总卖量

        // 循环读取 5 档的量价数据
        // Loop to read price/volume arrays
        for (int i = 0; i < 5; i++) {
            bp[i] = in.readLong();
            bv[i] = in.readLong();
            ap[i] = in.readLong();
            av[i] = in.readLong();
        }
    }

    // 克隆方法：用于在 Reducer 迭代器中深拷贝对象
    // Clone method: creates a deep copy for safe usage in Reducer iterators
    @Override
    public StockSnapshotWritable clone() {
        try {
            // 调用父类克隆
            StockSnapshotWritable copy = (StockSnapshotWritable) super.clone();
            // 手动深拷贝数组，防止引用指向同一个内存地址
            // Deep copy arrays to prevent reference sharing
            copy.bp = Arrays.copyOf(this.bp, 5);
            copy.bv = Arrays.copyOf(this.bv, 5);
            copy.ap = Arrays.copyOf(this.ap, 5);
            copy.av = Arrays.copyOf(this.av, 5);
            return copy;
        } catch (CloneNotSupportedException e) {
            throw new RuntimeException(e);
        }
    }

    // Getters and Setters (Accessors)
    public long getTradeTime() { return tradeTime; }
    public void setTradeTime(long tradeTime) { this.tradeTime = tradeTime; }

    public long[] getBp() { return bp; }
    public long[] getBv() { return bv; }
    public long[] getAp() { return ap; }
    public long[] getAv() { return av; }

    public long getTBidVol() { return tBidVol; }
    public void setTBidVol(long tBidVol) { this.tBidVol = tBidVol; }

    public long getTAskVol() { return tAskVol; }
    public void setTAskVol(long tAskVol) { this.tAskVol = tAskVol; }
}