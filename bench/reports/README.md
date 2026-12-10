# reports — 实验报告与原始数据

报告按里程碑命名,原始数据放在与报告同名的目录中:

```text
reports/
  M1a-20261222-write-throughput.md
  M1a-20261222-write-throughput/
    raw.csv
    env.txt
    run.sh
```

每份报告必须包含:

1. 环境:CPU/内存/SSD/OS/Go 版本;
2. 单一变量声明;
3. 负载参数与复跑命令;
4. 原始数据与图表;
5. 诚实结论(允许落后,必须定位原因)。

当前已有:

- [`M1a-20261210-resp-baseline.md`](M1a-20261210-resp-baseline.md) 与同名原始数据目录。

下一份报告按 M1b 的可观测性/对比实验继续归档。
