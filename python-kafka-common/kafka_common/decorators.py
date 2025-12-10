handler_registry = {}

def kafka_handler(topic: str):
    def wrapper(func):
        handler_registry[topic] = func
        return func
    return wrapper
