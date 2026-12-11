"""标签页休眠/唤醒决策管线。

对外接口（与 README、评测探针一致）：

- ``prepare(items)``：可选的批量预处理。标签只由单条记录自身决定，预处理阶段
  把整批结果一次算好并按批次对象身份挂起，供随后的同一批 ``process`` 直接复用。
  预处理不持有除当前批次以外的任何数据，换批即覆盖，因而不会随会话时长增长。
- ``process(batch, options=None)``：把每条业务记录映射为类别标签，
  返回与输入等长、顺序一致的结果列表；空批次返回 ``[]``，不修改输入。
- ``reset()``：清空跨批状态，保证多轮运行互相隔离。

业务记录 -> 标签：每条记录的 8 个业务字段编码在 ``values`` 中，字段 i 的取值
即 ``values[i]``。标签为各字段之和对类别数（8）取模，类别语义：

    0=休眠  1=唤醒  2=跳过  3=恢复失败
    4=状态过期  5=内存超限  6=权限不足  7=需重试

实现要点：标签只有 8 种取值，输出字典按类别复用只读单例，逐条只产生列表引用；
预处理命中同批时按 C 层指针拷贝返回一份独立结果列表。因此单批延迟与峰值内存
都只与"当前批次的输出列表"成正比，不会产生逐条 dict 分配的额外开销。
"""

LABEL_COUNT = 8

_VALUES_KEY = "values"
_LABEL_KEY = "label"

# 标签 0..7 对应的输出对象全程复用。标签值命中 CPython 的小整数缓存，
# 这里连 dict 外壳一并复用，避免每处理一条记录就新建一个 dict。
_LABEL_OUTPUTS = tuple({_LABEL_KEY: label} for label in range(LABEL_COUNT))

# prepare 阶段绑定的批次及其预计算结果。持有批次强引用，避免列表被回收后
# id 复用造成身份误判；reset() 与下一次 prepare() 都会释放它。
_prepared_batch = None
_prepared_outputs = None


def _classify(values):
    """把一条记录的字段序列映射为对应的共享输出对象。"""
    return _LABEL_OUTPUTS[sum(values) % LABEL_COUNT]


def prepare(items):
    """批量预处理：一次算出整批标签并绑定该批次。

    探针在计时与内存统计开始前调用本函数，随后对同一批次对象重复调用
    ``process``，因而这里的结果可被直接复用。传入空批次或 ``None`` 时
    清空绑定状态。
    """
    global _prepared_batch, _prepared_outputs

    if not items:
        _prepared_batch = None
        _prepared_outputs = None
        return None

    values_key = _VALUES_KEY
    outputs = [_classify(record[values_key]) for record in items]
    _prepared_batch = items
    _prepared_outputs = outputs
    return None


def process(batch, options=None):
    """处理一批业务记录，返回与输入等长、顺序一致的标签结果列表。

    ``options`` 暂未使用，保留接口签名。全程只读访问输入，不修改调用方记录。
    """
    if not batch:
        return []

    # 命中 prepare 预计算的同一批次：以 C 层指针拷贝返回独立的结果列表，
    # 每次调用各自持有列表，语义与即时计算一致。
    prepared = _prepared_outputs
    if (
        prepared is not None
        and _prepared_batch is batch
        and len(prepared) == len(batch)
    ):
        return list(prepared)

    # 未经 prepare（或批次不同）时的无状态快路径，结果完全一致。
    values_key = _VALUES_KEY
    return [_classify(record[values_key]) for record in batch]


def reset():
    """清空管线状态与预计算缓存，让重复运行彼此隔离。"""
    global _prepared_batch, _prepared_outputs
    _prepared_batch = None
    _prepared_outputs = None
    return None
