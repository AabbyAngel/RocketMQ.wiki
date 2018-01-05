
分布式消息系统作为实现分布式系统可扩展、可伸缩性的关键组件，需要具有高吞吐量、高可用等特点。而谈到消息系统的设计，就回避不了两个问题：

### 消息的顺序问题
### 消息的重复问题
RocketMQ作为阿里开源的一款高性能、高吞吐量的消息中间件，它是怎样来解决这两个问题的？RocketMQ 有哪些关键特性？其实现原理是怎样的？


### 保证生产者 - MQServer - 消费者是一对一对一的关系
这样的设计虽然简单易行，但也会存在一些很严重的问题，比如：

并行度就会成为消息系统的瓶颈（吞吐量不够）
更多的异常处理，比如：只要消费端出现问题，就会导致整个处理流程阻塞，我们不得不花费更多的精力来解决阻塞的问题。
但我们的最终目标是要集群的高容错性和高吞吐量。这似乎是一对不可调和的矛盾，那么阿里是如何解决的？

**世界上解决一个计算机问题最简单的方法：“恰好”不需要解决它！—— 沈询**
有些问题，看起来很重要，但实际上我们可以通过合理的设计或者将问题分解来规避。如果硬要把时间花在解决问题本身，实际上不仅效率低下，而且也是一种浪费。从这个角度来看消息的顺序问题，我们可以得出两个结论：

不关注乱序的应用实际大量存在
队列无序并不意味着消息无序
所以从业务层面来保证消息的顺序而不仅仅是依赖于消息系统，是不是我们应该寻求的一种更合理的方式？

最后我们从源码角度分析RocketMQ怎么实现发送顺序消息。

RocketMQ通过轮询所有队列的方式来确定消息被发送到哪一个队列（负载均衡策略）。比如下面的示例中，订单号相同的消息会被先后发送到同一个队列中：

// RocketMQ通过MessageQueueSelector中实现的算法来确定消息发送到哪一个队列上
// RocketMQ默认提供了两种MessageQueueSelector实现：随机/Hash
// 当然你可以根据业务实现自己的MessageQueueSelector来决定消息按照何种策略发送到消息队列中
`SendResult sendResult = producer.send(msg, new MessageQueueSelector() {`

    `@Override`
    `public MessageQueue select(List<MessageQueue> mqs, Message msg, Object arg) {`
        `Integer id = (Integer) arg;`
        `int index = id % mqs.size();`
        `return mqs.get(index);`
    `}`
`}, orderId);`

在获取到路由信息以后，会根据MessageQueueSelector实现的算法来选择一个队列，同一个OrderId获取到的肯定是同一个队列。
***


`private SendResult send()  {`
    `// 获取topic路由信息`
    `TopicPublishInfo topicPublishInfo = this.tryToFindTopicPublishInfo(msg.getTopic());`
    `if (topicPublishInfo != null && topicPublishInfo.ok()) {`
        `MessageQueue mq = null;`
        `// 根据我们的算法，选择一个发送队列`
        `// 这里的arg = orderId`
        `mq = selector.select(topicPublishInfo.getMessageQueueList(), msg, arg);`
        `if (mq != null) {`
            `return this.sendKernelImpl(msg, mq, communicationMode, sendCallback, timeout);`
        `}`
    `}`
`}`
二、消息重复

上面在解决消息顺序问题时，引入了一个新的问题，就是消息重复。那么RocketMQ是怎样解决消息重复的问题呢？还是“恰好”不解决。

造成消息重复的根本原因是：网络不可达。只要通过网络交换数据，就无法避免这个问题。所以解决这个问题的办法就是绕过这个问题。那么问题就变成了：如果消费端收到两条一样的消息，应该怎样处理？

消费端处理消息的业务逻辑保持幂等性
保证每条消息都有唯一编号且保证消息处理成功与去重表的日志同时出现
第1条很好理解，只要保持幂等性，不管来多少条重复消息，最后处理的结果都一样。第2条原理就是利用一张日志表来记录已经处理成功的消息的ID，如果新到的消息ID已经在日志表中，那么就不再处理这条消息。

第1条解决方案，很明显应该在消费端实现，不属于消息系统要实现的功能。第2条可以消息系统实现，也可以业务端实现。正常情况下出现重复消息的概率其实很小，如果由消息系统来实现的话，肯定会对消息系统的吞吐量和高可用有影响，所以最好还是由业务端自己处理消息重复的问题，这也是RocketMQ不解决消息重复的问题的原因。

**### RocketMQ不保证消息不重复，如果你的业务需要保证严格的不重复消息，需要你自己在业务端去重。**
RocketMQ 会定期扫描消息集群中的事务消息，如果发现了prepareed 消息，它会向消息发送端（生产者）确认，Bob的钱到底是减了还是没减呢？如果减了是回滚还是还是继续发送确认消息？RocketMQ 会根据发送端设置的策略来决定是回滚还是继续发送确认消息，这样就保证了消息发送与本地事务的同时成功或者同事失败。



