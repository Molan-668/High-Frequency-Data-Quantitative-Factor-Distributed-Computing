import org.apache.hadoop.io.Writable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

// 因子数组类，封装 double[] 以便在 Hadoop 中传输
// Wrapper for double array to allow Hadoop serialization
public class FactorArrayWritable implements Writable {

    // 存储 20 个因子值
    // Stores the 20 calculated factor values
    private double[] factors;

    // 无参构造函数
    // No-arg constructor
    public FactorArrayWritable() {
        this.factors = new double[0];
    }

    // 带参构造函数
    // Constructor with data
    public FactorArrayWritable(double[] factors) {
        this.factors = factors;
    }

    // 获取内部因子数组
    // Getter for the factor array
    public double[] getFactors() {
        return factors;
    }

    // 序列化：写入数组长度和内容
    // Serialization: write array length followed by elements
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(factors.length); // 先写入长度
        for (double f : factors) {
            out.writeDouble(f);       // 再依次写入每个 double
        }
    }

    // 反序列化：读取数组长度和内容
    // Deserialization: read array length followed by elements
    @Override
    public void readFields(DataInput in) throws IOException {
        int length = in.readInt();    // 读取长度
        factors = new double[length]; // 初始化数组
        for (int i = 0; i < length; i++) {
            factors[i] = in.readDouble(); // 填充数据
        }
    }

    // 转换为字符串，用于调试或文本输出
    // Convert to string for debugging or text output
    @Override
    public String toString() {
        return Arrays.toString(factors);
    }
}