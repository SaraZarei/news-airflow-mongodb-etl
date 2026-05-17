# news_pipeline package
from news_pipeline.extract    import fetch_news
from news_pipeline.transform  import transform_articles
from news_pipeline.load_mongo import load_articles_to_mongo, get_mongo_client

__all__ = [
    "fetch_news",
    "transform_articles",
    "load_articles_to_mongo",
    "get_mongo_client",
]
