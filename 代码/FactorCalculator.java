// 因子计算器工具类
// Utility class for calculating quantitative factors
public class FactorCalculator {

    // 定义档位数量 N=5
    // Number of price levels
    private static final int N = 5;

    // 定义极小值，用于防止除以零，确保数值稳定性
    // Small epsilon value to prevent division by zero errors
    private static final double EPSILON = 1e-7;

    /**
     * 计算单条数据的因子
     * Calculate factors for a single snapshot
     * @param curr 当前时刻的快照 (Current snapshot)
     * @param prev 前一时刻的快照 (Previous snapshot, can be null)
     * @return 包含20个因子值的数组 (Array of 20 calculated factors)
     */
    public static double[] calculate(StockSnapshotWritable curr, StockSnapshotWritable prev) {
        // 初始化结果数组
        // Initialize result array
        double[] f = new double[20];

        // 获取当前快照的量价数组引用
        // Get references to price/volume arrays
        long[] bp = curr.getBp();
        long[] bv = curr.getBv();
        long[] ap = curr.getAp();
        long[] av = curr.getAv();

        // 定义中间变量用于累加求和
        // Intermediate variables for sums
        double sumBv = 0, sumAv = 0, sumBpBv = 0, sumApAv = 0;
        double sumBvDivI = 0, sumAvDivI = 0;

        // 遍历 5 个档位进行基础数据统计
        // Loop through 5 levels to calculate basic statistics
        for (int i = 0; i < N; i++) {
            sumBv += bv[i]; // 累加买量
            sumAv += av[i]; // 累加卖量
            sumBpBv += (double) bp[i] * bv[i]; // 累加买单金额 (价*量)
            sumApAv += (double) ap[i] * av[i]; // 累加卖单金额 (价*量)

            // 计算按档位衰减的量 (量 / 档位序号)
            // Calculate decayed volume (volume / level index)
            // i从0开始，所以档位是 i+1
            sumBvDivI += (double) bv[i] / (i + 1);
            sumAvDivI += (double) av[i] / (i + 1);
        }

        // 计算总深度 (买量+卖量)
        // Calculate total depth
        double totalDepthSum = sumBv + sumAv;

        // --- 开始计算 20 个因子 (所有分母均加入 EPSILON 防止报错) ---
        // --- Start calculating 20 factors (adding EPSILON to denominators) ---

        // 因子 1: 最优价差 (卖一价 - 买一价)
        // Factor 1: Spread
        f[0] = (double) ap[0] - bp[0];

        // 计算中间价 (卖一 + 买一) / 2
        // Calculate mid-price
        double midPrice = ((double) ap[0] + bp[0]) / 2.0;

        // 因子 2: 相对价差 (价差 / 中间价)
        // Factor 2: Relative Spread
        f[1] = f[0] / (midPrice + EPSILON);

        // 因子 3: 中间价本身
        // Factor 3: Mid Price
        f[2] = midPrice;

        // 因子 4: 买一不平衡 ( (买一量 - 卖一量) / (买一量 + 卖一量) )
        // Factor 4: Level 1 Imbalance
        double vol1Sum = (double) bv[0] + av[0];
        f[3] = ((double) bv[0] - av[0]) / (vol1Sum + EPSILON);

        // 因子 5: 多档不平衡 ( (总买量 - 总卖量) / 总深度 )
        // Factor 5: Multi-level Imbalance
        f[4] = (sumBv - sumAv) / (totalDepthSum + EPSILON);

        // 因子 6: 买方深度 (总买量)
        // Factor 6: Bid Depth
        f[5] = sumBv;

        // 因子 7: 卖方深度 (总卖量)
        // Factor 7: Ask Depth
        f[6] = sumAv;

        // 因子 8: 深度差 (买量 - 卖量)
        // Factor 8: Depth Difference
        f[7] = sumBv - sumAv;

        // 因子 9: 深度比 (买量 / 卖量)
        // Factor 9: Depth Ratio
        f[8] = sumBv / (sumAv + EPSILON);

        // 因子 10: 全市场买卖量平衡指数
        // Factor 10: Market-wide Volume Imbalance
        double totalMktVol = (double) curr.getTBidVol() + curr.getTAskVol();
        f[9] = ((double) curr.getTBidVol() - curr.getTAskVol()) / (totalMktVol + EPSILON);

        // 因子 11: 买方加权价格 (VWAP Bid)
        // Factor 11: VWAP Bid
        f[10] = sumBpBv / (sumBv + EPSILON);

        // 因子 12: 卖方加权价格 (VWAP Ask)
        // Factor 12: VWAP Ask
        f[11] = sumApAv / (sumAv + EPSILON);

        // 因子 13: 加权中间价 (综合加权)
        // Factor 13: Weighted Mid Price
        f[12] = (sumBpBv + sumApAv) / (totalDepthSum + EPSILON);

        // 因子 14: 加权价差 (VWAP Ask - VWAP Bid)
        // Factor 14: Weighted Spread
        f[13] = f[11] - f[10];

        // 因子 15: 买卖密度差 (平均买量 - 平均卖量)
        // Factor 15: Density Difference
        f[14] = (sumBv / N) - (sumAv / N);

        // 因子 16: 买卖不对称度 (按档位衰减后的差 / 和)
        // Factor 16: Asymmetry
        double sumDecay = sumBvDivI + sumAvDivI;
        f[15] = (sumBvDivI - sumAvDivI) / (sumDecay + EPSILON);

        // --- 动态因子 (需要前一时刻的数据) ---
        // --- Dynamic Factors (Require previous snapshot) ---
        if (prev != null) {
            // 因子 17: 最优价变动 (当前卖一 - 上一刻卖一)
            // Factor 17: Price Change
            f[16] = (double) ap[0] - prev.getAp()[0];

            // 因子 18: 中间价变动
            // Factor 18: Mid Price Change
            double prevMid = ((double) prev.getAp()[0] + prev.getBp()[0]) / 2.0;
            f[17] = midPrice - prevMid;

            // 计算上一刻的深度比
            // Calculate previous depth ratio
            double prevSumBv = 0, prevSumAv = 0;
            for(int i=0; i<N; i++) {
                prevSumBv += prev.getBv()[i];
                prevSumAv += prev.getAv()[i];
            }
            double prevRatio = prevSumBv / (prevSumAv + EPSILON);

            // 因子 19: 深度比变动
            // Factor 19: Depth Ratio Change
            f[18] = f[8] - prevRatio;
        } else {
            // 如果没有前一笔数据 (如第一笔)，动态因子设为0
            // Set dynamic factors to 0 if no previous data exists
            f[16] = 0.0;
            f[17] = 0.0;
            f[18] = 0.0;
        }

        // 因子 20: 价压指标 (价差 / 总深度)
        // Factor 20: Price Pressure
        f[19] = f[0] / (totalDepthSum + EPSILON);

        // 返回计算结果
        return f;
    }
}