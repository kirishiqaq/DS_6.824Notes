## 关注点

The run-time system takes care of the details of **partitioning the input data**, **scheduling the program’s execution across a set of machines**, **handling machine failures**, and **managing the required inter-machine communication**.

- 如何分割输入数据。

- [分布式集群](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=分布式集群&zhida_source=entity)的调度。

- 机器的错误处理。

- 集群机器间的通信。

#### Pagenotes

[MapReduce中的Map和Reduce函数分别是什么作用？_map和reduce分别做什么-CSDN博客](https://blog.csdn.net/qq_51447496/article/details/132747464)

[【论文阅读笔记】MapReduce: Simplified Data Processing on Large Clusters_mapreduce simplified data processing-CSDN博客](https://blog.csdn.net/hzf0701/article/details/138770454)

[（超详细）MapReduce工作原理及基础编程_mapreduce编程-CSDN博客](https://blog.csdn.net/JunLeon/article/details/121051075)

#### classnotes


Master将任务分发给Workers  所需执行的函数保存在Worker上；

map任务在Worker本地磁盘 写入所生成的文件 最终得到所有的map任务的结果，使用Reduce任务进行数据处理（规约？）

一个reduce任务处理某个K值所对应的 map任务得到的映射

需要该Reduce Worker服务器与这些Worker服务器进行通信 得到所需的全部数据后，执行reduce函数进行其emit运算，将得到的结果写入文件集群服务器中的某个文件中

输入数据保存在GFS中 

GFS将大的数据集分散存储在各个服务器上 通常以64MB为单位。

在设计上尽量避免网络传输  

HOW? Examples:GFS与Worker在同个服务器集上，即绝大多数的Map任务和其对应存储数据的物理位置在同一台机器上;

Map的输出被存储在本地，无需将immedate data全部传送；

Shuffle过程的目标是对Map阶段输出的**键**值对进行重新排序和分组，以便Reduce阶段可以对具有相同**键**的所有值进行聚合处理。（数据行存储转换为列存储）

**思考 a different definition？ 一个更像stream的流式reduce操作**

多轮Reduce操作也可能采用了相同的方式存储数据，但为了容错性，无论如何都需要通过网络通信保存几个副本。（2004）

多个通信速度更快的根节点（A Typical Date Center Network）和根交换机->更大的网络吞吐量。（2020）

现代的Map Reduce可以从任何地方获取数据。





We realized that most of our computations involved applying a map operation to each logical record’ in our input in order to compute a set of intermediate key/value pairs, and then applying a reduce operation to all the values that shared the same key in order to combine the derived data appropriately. Our use of a functional model with user-specified map and reduce operations allows us to parallelize large computations easily and to use reexecution as the primary mechanism for fault tolerance.

计算任务中需要对输入数据进行大量处理进行大量的映射操作，设计的M任务->KV映射 R任务->规约得到数据



## Programming Model

MapReduce 的模型原理是：对 input key/value pairs 对进行处理，生成对应的 output key/value pairs，这两步通过 Map 函数和 Reduce 函数来完成。

- **Map**：由用户编写，接受一个 input key/value pair ，生成一个 intermediate key/value pairs 的集合，MapReduce Libray 将所有具有相同 intermediate key 的 value 集合一起后传递给 Reduce 函数。
- **Reduce**：由用户编写，接受一个 intermediate key 和一个对应这个 key 的 value 集合，Reduce 函数会合并这些 value，生成一个较小的 value 集合。一般而言每次 Reduce 只产生 0 个或 1 个 output value。通常会使用迭代器将 intermediate value 传递给 Reduce 函数，这样就可以处理一些大到无法全部放入内存的 value 集合了。

映射与规约  简单的例子

### Example

例如，统计一个很大的文档集合中每个单词的出现次数，伪代码如下：

```cpp
map(String key, String value):
    // key: document name
    // value: document contents
    for each word w in value:
        EmitIntermediate(w, "1");

reduce(String key, Iterator values):
    // key: a word
    // values: a list of counts
    int result = 0;
    for each v in values:
        result += ParseInt(v);
    Emit(AsString(result));
```

map( ) 会输出文档中的每个词以及这个词的出现次数，在上面的例子中出现次数就是 1 。

reduce( ) 则把 map( ) 生成的每个词的出现次数进行累加。

### Type

尽上述[伪代码](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=2&q=伪代码&zhida_source=entity)中的输入与输出都是 String，但是 map() 和 reduce() 的输入属于是有具体类型的：

```
map (k1,v1) → list(k2,v2)
reduce (k2,list(v2)) → list(v2)
```

### More Examples

更多 MapReduce 的例子如下：

- **Distributed Grep**：Map 函数输出符合匹配规则的一行，Reduce 函数将中间数据复制到输出中。
- **Count of URL Access Frequency**：Map 函数处理网页的访问日志，输出 (URL,1)，Reduce 函数将相同 URL 的 value 进行累加，得到 (URL,total count)。
- **Reverse Web-Link Graph**
- **Term-Vector per Host**
- **Inverted Index**
- **Distributed Sort**

![image-20241007204853492](C:\Users\asus\AppData\Roaming\Typora\typora-user-images\image-20241007204853492.png)

执行流程如下：

1. 将 input files 分割成 M 片，每个数据片一般为 16MB ~ 64MB，接着会在集群中创建多个程序副本。
2. 这些程序副本中有一个特殊的 master，其他的为 worker，master 会将任务分配给 worker。一共有 M 个 map 任务或 R 个 reduce 任务，master 会将一个 map 或 reduce 任务分配给一个闲置的 worker。
3. 被分配了 map 任务的 worker 会读入对应的 input files split 内容，解析出 key/value paris ，然后将其传给用户定义的 Map 函数，由 map 函数生成的 intermediate key/value pairs 会被缓存至内存中。
4. 内存中缓存的 key/value pairs 会被 partitioning function 分成 R 个 regions ，并被周期性地写入到本地磁盘上。这些 key/value pairs 在磁盘上的存储位置会被回传给 master，然后由 master 负责将存储位置传给 reduce worker。
5. Reduce [worker](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=6&q=worker&zhida_source=entity) 收到 master 发来的数据存储位置后，通过 RPC 从 map worker 所在主机的磁盘上读取这些缓存数据。当 reduce worker 读取了所有的 intermediate key/value pairs 后，会对 key 进行排序令所有具有相同 key 的数据聚集在一起。要进行排序的原因是，通常而言许多不同 key 的数据会被映射到同一 reduce 任务上。如果数据过大无法在内存中完成排序，则需要进行[外部排序](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=外部排序&zhida_source=entity)。
6. Reduce worker 会遍历排序后的中间数据，对于每一个唯一的 intermediate key，redcuer worker 会将这个 key 和对应的 value 集合传给用户定义的 Reduce 函数。Reduce 函数的输出结果会被追加到这个 reduce 分区中的一个最终 output file。
7. 当所有的 map 和 reduce 任务都完成后，master 会唤醒[用户程序](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=用户程序&zhida_source=entity)，此时，用户程序对 MapReduce 的调用才会返回。

当成功完成调用后，MapReduce 的输出结果会被存放至 R 个 output files 中（每个 Reduce 对应一个 files）。通常而言，用户不需要将这 R 个 output files 进行合并，因为用户经常会将这些文件再作为其他 MapReduce 的输入。

处理大型的复杂任务的方法  ”拆分“任务 利用多个worker机器完成任务后  以RPC的方式得到输出.

### Master Data Structures

存储了每个 Map 和 Reduce 任务的状态（idle, in-progress, completed），以及 woker 机器的标识。

Master 就像一个 conduit，将 intermediate file 的存储位置从 Map 传递给 Reduce。对于每一个完成的 Map 任务，master 存储了其产生的 R 个 intermediate file 的大小与位置。当 Map 任务完成时，master 会接收到代大小和位置的更新信息，这些信息会被以增量推送的形式 push 给处于 in-progress 状态的 worker。

一条工作机制  Master作为传递手段  传递工作状态信息.

### Fault Tolerance

##### Worker Failure

Master 会周期性地对每个 worker 发送 ping 命令。如果在一个时间范围内 master 没有收到来自 worker 的回复，master 就会将这个 worker 标记为[失效状态](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=失效状态&zhida_source=entity)（failed）。这个失效的 worker 的完成的所有 Map 任务都将被重设为初始的 idle 状态，然后这些任务就可以被分配给其他的 worker，Reduce 任务也是同样的。

注意，当 worker 故障时，由于 Map 的输出存储在机器的本地磁盘上，所以必须重新执行，而 Reduce 的输出则存储在一个 global file system 中， 不必重新执行。

某台worker故障时，其所处理的Map任务被分给其他worker重新执行

##### Master Failure

应对 master 故障的一个简单有效的方法是将 Master Data Structures 定期写入到磁盘上，即在磁盘上写入一个 checkpoint。如果 master 任务失效了，就可以从最后一个 checkpoint 上启动另一个 master。

作者的实现如果 master 失效，就会中止所有 MapReduce 计算，用户可以检查到这个失效状态，并根据需要来决定是否需要重新执行 MapReduce。

master机器故障时可以保留当前“工作数据数据“,根据实际决定是否需要重新执行.

##### Semantics in the Presence of Failures

主要是解决多次 Map 或 Reduce 任务提交的幂等性问题，通过以下方式来保证[原子性](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=原子性&zhida_source=entity)：

1.**Map**：如果 master 再次接受到同个 Map 任务的完成消息，则会忽略。2.**Reduce**：Redcue 任务则通过原子方式将临时文件重命名为最终输出文件。

多次提交下对生成结果的强弱语义的影响.

### Locality

尽量将输入数据存储在本地磁盘上，避免通过网络传输，且 Map 任务通常在包含了输入数据的机器或就近的机器上执行。这样可以保证大部分的输入数据都能从本地机器读取，节省网络传输消耗。
调用物理位置更近的”数据“.

### Task Granularity

理想中情况下，M 和 R 应该比集群中 worker 数量要多得多，即保证任务粒度越小越好。

但是 master 中因为要执行 **O(M+R)** 次调度，从而内存中需要保存 **O(M\*R)** 个状态，因此对 M 和 R 的实际取值是有一定限制的。

R 通常由用户指定，M 则需要取一个合适值，使得每一个 Map 任务都是处理大约 16MB ~ 64MB 的输入数据。

作者推荐的示例是，2000 台 worker 时，M = 200000，R = 5000。

任务粒度的规定.

### Backup Tasks

有时候 MapReduce 中会出现这么一种情况：某台机器需要花费很长的时间才能完成最后的几个 Map 和 Reduce任务，从而拖累了整个 MapReduce 的执行时间，这种机器被称为 straggler 。通常 straggler 的出现原因是由于机器磁盘出现问题，或[集群调度系统](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=集群调度系统&zhida_source=entity)在这台机器上又分配了其他任务等等。

作者使用了一个通用机制来解决 straggler 问题，具体实现是通过在 MapReduce 快完成时，master 会把处于 in-progress，即仍在处理中的任务进行备份，通过 backup 进程执行。无论是原始进程还是 backup 进程执行完成，都视做整体的 MapReduce 完成。

这种备份处理机制只会占用比正常情况多几个百分点的计算资源，在处理某些任务，比如后文的排序任务时，关闭了备份处理机制的情况要比正常情况多花费 44% 时间完成。

用过备份任务提升总体效率（以解决straggler问题的方式）

## Refinements

传统MR的扩展

### Partitioning Function

一个默认的分区函数是 **hash(key) mod R** ，然而在某些情况下，其他一些分区函数会有奇效。

比如，输出的 key 为URLs，我们希望所有同个主机的 entries 都存放在同个 output file 中，此时可以使用 **hash(Hostname(urlkey)) mod R** 作为分区函数，这样就可以保证所有来自同个主机的 URLs 都保存在至同个 output file 中。

### Ordering Guarantees

作者确保在一个给定的 partition 内，intermediate key/value pairs 是按照 key 的[递增顺序](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=递增顺序&zhida_source=entity)处理的。

### Combiner Function

减少网络传输的中间数据量

### Input and Output Types

MapReduce Library 支持多种不同的输入数据形式，例如，"text" mode 的输入的每一行为一个 key/value pair，其中 key 为文件的 offset，value 为行的内容。

### Side-effects

### Skipping Bad Records

### Local Execution

### Status Information

### Counters

MapReduce Library 提供了一种 Counter Facility 来统计不同事件发生的次数，比如用户可能想统计已经处理了多少个单词、已经索引了多少篇文档等。

为了使用 Counter Facility ，用户需要在程序中创建一个具名的 counter 对象，并在 Map 和 Reduce 函数中进行自增：

```cpp
Counter* uppercase;
uppercase = GetCounter("uppercase");

map(String name, String contents):
    for each word w in contents:
        if (IsCapitalized(w)):
          uppercase->Increment();
        EmitIntermediate(w, "1");
```

这些 counter 的值会周期性地从各个 worker 中传给 master （在 ping 包中），master 对这些执行成功的 Map 和 Reduce 任务的 counter 值进行累加，当一个 MapReduce 完成后，再返回给用户。

Counter 的当前值也会显示在 master 的状态页上，这样用户就能看到当前的计算进度。当对 counter 值进行累加时，master 需要检查重复执行的 Map 和 Reduce 任务，避免重复累加。

Counter Facility 对于 MapReduce 的完整性检查十分有用，例如有时候用户需要确保 output key/value pairs 的数量精确等于 input key/value paris。

## Performance

作者通过两个计算任务来衡量 MapReduce 的性能，一个是在大约 1TB 的数据中进行特定的[模式匹配](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=模式匹配&zhida_source=entity)，另一个是对大约 1TB 的数据进行排序。

### Cluster Configuration

1800 台机器组成的集群，每台机器配置 2 个 2Ghz 的 Intel Xeon CPU，4GB 内存，两个 160GB 硬盘和一个千兆网卡。

### GREP

grep 任务需要扫描大概 10^10 个 100-byte 大小的记录，从中查找出现概率较小的 3 个字符（出现 92337 次）。输入数据以大约 64MB 的大小进行分割（M = 15000），输出数据保存至一个文件中（R = 1）。

下图显示了 [grep](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=2&q=grep&zhida_source=entity) 的计算过程，Y 轴为输入数据的处理速度，处理速度随着参与计算的机器数量而增加，当有 1764 台 worker 参与计算时，计算速度达到了峰值 30GB/s。当 Map 任务结束时，即在约 80 秒后，处理速度降为 0。

整个计算过程大约耗费了 150 秒，包括了大约 60 秒的[启动阶段](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=启动阶段&zhida_source=entity)。

![image-20241008194923857](C:\Users\asus\AppData\Roaming\Typora\typora-user-images\image-20241008194923857.png)

### Sort

sort 任务也需要处理 10^10 个 100-byte 大小的记录，Map 函数先从文本行中解析出 100-byte 大小的 key 作为排序的依据，再把这个 key 与对应的文本行作为 intermediate key/value pair 输出。Reduce 函数则不对 intermediate key/value pair 进行任何改变，直接输出。最终的排序结果会输出到一个 2-way replicated GFS files 中，即输出的数据为 2TB。

输入数据以大约 64MB 的大小进行分割（M = 15000），排序后的输出数据则保存至 4000 个文件中（R = 4000）。

下图 (a) 显示了正常的执行过程， (b) 显示了没有备份处理机制的执行过程，(c) 显示了模拟部分 worker 故障的执行过程。

**可以看出，(b) 的耗时比 (a) 增加了许多（约 44%）， (c) 的图中显示了一些为负的处理速度，这是由于执行 Map 任务的 worker 被 kill 了，Map 任务丢失而导致的，(c) 的耗时比 (a) 大约多了 5%。**

![img](https://pic4.zhimg.com/v2-a5eedef2d5a54e97d0bf22de1f613f29_r.jpg)

模式匹配任务和排序任务

排序任务中，对是否有备份处理机制带来的效率提升进行了对比。

## Experience

MapReduce Library 从 2003 年 1 月完成了第一个版本，之后在 Google 内部各个领域得到了广泛应用，包括：

- 大规模的机器学习问题。
- Google News 和 Froogle 的集群问题
- 从用户查询产品的报告中抽取数据，例如 Google Zeitgeist
- 从大量应用和新产品的网页中提取信息
- 大规模的图形计算

改进包含了局部优化、跨工作机执行任务的动态负载平衡等

![image-20241008195511300](C:\Users\asus\AppData\Roaming\Typora\typora-user-images\image-20241008195511300.png)

MR实例的增长情况；

![image-20241008195549464](C:\Users\asus\AppData\Roaming\Typora\typora-user-images\image-20241008195549464.png)

2004 年 8 月MapReduce库使用资源的情况；

### Large-Scale Indexing

目前为止，MapReduce 在 Google 内部最有意义的应用就是重写了 Google web search service 使用的 Index system。

Index system 的输入是[爬虫](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=爬虫&zhida_source=entity)爬取的海量文档，这些文档保存在 GFS 中，超过 20TB，Index system 通过一系列的 MapReduce 来建立索引（大约 5 到 10 次）。

## Conclusions

MapReduce programming model 在 Google 内部得到了广泛的成功应用，作者将这些成功归为以下几个方面：

- 高度封装，没有分布式经验的程序员也能十分容易地使用。
- 可处理大量不同类型问题，例如可以生成用于 Google web search service 使用的数据、用于排序、用于数据挖掘、用于机器学习的数据等等。
- 在数千台机器组成的大型集群上部署了 MapReduce 实现，这样能更有效地利用这些计算资源，且能在处理其他需要大量计算的问题上用到。

MapReduce ：

- Restricting 编程模型使得并行和[分布式计算](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=分布式计算&zhida_source=entity)变得容易，也易于构建具有容错性的计算环境。
- 网络带宽是稀有资源，MapReduce 中的许多优化都是为了减少网络传输，例如本地化[读取策略](https://zhida.zhihu.com/search?content_id=102541346&content_type=Article&match_order=1&q=读取策略&zhida_source=entity)，中间文件写入本地磁盘、只写入一份中间文件等。
- 多次执行相同任务可以减少性能缓慢的机器带来的影响，同时还能解决由于机器故障导致的数据丢失问题。







