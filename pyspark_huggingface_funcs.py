"""مولّد تلقائياً — مكتبة pyspark_huggingface لـ APL.

مكتبة pyspark_huggingface للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية pyspark_huggingface، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

PYSPARK_HUGGINGFACE_FUNCS = {
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_شارد": "pyspark_huggingface.huggingface_source.Shard",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_داتاسيتس_ريدير": "pyspark_huggingface.huggingface_source.HuggingFaceDatasetsReader",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_داتاسيتس_ريدير_اقرأ": "pyspark_huggingface.huggingface_source.HuggingFaceDatasetsReader.read",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_داتاسيتس_ريدير_بارتيتيونس": "pyspark_huggingface.huggingface_source.HuggingFaceDatasetsReader.partitions",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_ساورك": "pyspark_huggingface.huggingface_source.HuggingFaceSource",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_ساورك_اسم": "pyspark_huggingface.huggingface_source.HuggingFaceSource.name",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_ساورك_ريدير": "pyspark_huggingface.huggingface_source.HuggingFaceSource.reader",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_ساورك_ستشيما": "pyspark_huggingface.huggingface_source.HuggingFaceSource.schema",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_بوكيت_اديتيونس_ميساج": "pyspark_huggingface.huggingface_sink.HuggingFaceBucketAdditionsMessage",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_بوكيتس_وريتير": "pyspark_huggingface.huggingface_sink.HuggingFaceBucketsWriter",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_بوكيتس_وريتير_ابورت": "pyspark_huggingface.huggingface_sink.HuggingFaceBucketsWriter.abort",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_بوكيتس_وريتير_اكتب": "pyspark_huggingface.huggingface_sink.HuggingFaceBucketsWriter.write",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_بوكيتس_وريتير_كوميت": "pyspark_huggingface.huggingface_sink.HuggingFaceBucketsWriter.commit",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_داتاسيتس_وريتير": "pyspark_huggingface.huggingface_sink.HuggingFaceDatasetsWriter",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_داتاسيتس_وريتير_ابورت": "pyspark_huggingface.huggingface_sink.HuggingFaceDatasetsWriter.abort",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_داتاسيتس_وريتير_اكتب": "pyspark_huggingface.huggingface_sink.HuggingFaceDatasetsWriter.write",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_داتاسيتس_وريتير_كوميت": "pyspark_huggingface.huggingface_sink.HuggingFaceDatasetsWriter.commit",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_سينك": "pyspark_huggingface.huggingface_sink.HuggingFaceSink",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_سينك_اسم": "pyspark_huggingface.huggingface_sink.HuggingFaceSink.name",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_سينك_وريتير": "pyspark_huggingface.huggingface_sink.HuggingFaceSink.writer",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_هوجينج_فاك_كوميت_ميساج": "pyspark_huggingface.huggingface_sink.HuggingFaceCommitMessage",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس": "pyspark_huggingface.huggingface.HuggingFaceDatasets",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس_اسم": "pyspark_huggingface.huggingface.HuggingFaceDatasets.name",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس_جلب_ساورك": "pyspark_huggingface.huggingface.HuggingFaceDatasets.get_source",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس_جلب_سينك": "pyspark_huggingface.huggingface.HuggingFaceDatasets.get_sink",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس_ريدير": "pyspark_huggingface.huggingface.HuggingFaceDatasets.reader",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس_ستشيما": "pyspark_huggingface.huggingface.HuggingFaceDatasets.schema",
    "بيسبارك_هوجينجفاك_هوجينجفاك_هوجينج_فاك_داتاسيتس_وريتير": "pyspark_huggingface.huggingface.HuggingFaceDatasets.writer",
}

PYSPARK_HUGGINGFACE_CONSTS = {
    "بيسبارك_هوجينجفاك_كومبات_داتاساورك_TYPE_تشيكينج": "pyspark_huggingface.compat.datasource.TYPE_CHECKING",
    "بيسبارك_هوجينجفاك_هوجينجفاك_TYPE_تشيكينج": "pyspark_huggingface.huggingface.TYPE_CHECKING",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_TYPE_تشيكينج": "pyspark_huggingface.huggingface_source.TYPE_CHECKING",
    "بيسبارك_هوجينجفاك_هوجينجفاك_ساورك_هوجينج_فاك_ساورك_افتراضي_SPLIT": "pyspark_huggingface.huggingface_source.HuggingFaceSource.DEFAULT_SPLIT",
    "بيسبارك_هوجينجفاك_هوجينجفاك_سينك_TYPE_تشيكينج": "pyspark_huggingface.huggingface_sink.TYPE_CHECKING",
}

IMPORT_MODULES = ['pyspark_huggingface', 'pyspark_huggingface.compat.datasource', 'pyspark_huggingface.huggingface', 'pyspark_huggingface.huggingface_sink', 'pyspark_huggingface.huggingface_source']
IMPORT_CHECK = r"(?<![\w.])(?:pyspark_huggingface)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

PYSPARK_HUGGINGFACE_HELP = [
    "# pyspark_huggingface - مكتبة pyspark_huggingface للغة APL",
]

_PYSPARK_HUGGINGFACE_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _pyspark_huggingface_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in PYSPARK_HUGGINGFACE_CONSTS:
        return PYSPARK_HUGGINGFACE_CONSTS[word]
    if word in PYSPARK_HUGGINGFACE_FUNCS:
        return PYSPARK_HUGGINGFACE_FUNCS[word] + (open_paren or "")
    return match.group(0)


def PYSPARK_HUGGINGFACE_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _PYSPARK_HUGGINGFACE_TOKEN.sub(_pyspark_huggingface_replace, text)
