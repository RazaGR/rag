from haystack.dataclasses.document import Document
from haystack_integrations.document_stores.qdrant import QdrantDocumentStore
from haystack.components.converters import PyPDFToDocument
from pathlib import Path
from haystack_integrations.components.retrievers.qdrant import QdrantEmbeddingRetriever
from haystack import Pipeline

from haystack_integrations.components.embedders.ollama import OllamaDocumentEmbedder

from haystack.components.preprocessors import DocumentCleaner, DocumentSplitter

from haystack.components.converters import PyPDFToDocument
from haystack.components.writers import DocumentWriter
from haystack.document_stores.types import DuplicatePolicy
from haystack_integrations.components.embedders.ollama import OllamaTextEmbedder
from haystack.components.embedders import (
    SentenceTransformersTextEmbedder,
    SentenceTransformersDocumentEmbedder,
)

from haystack.components.builders import PromptBuilder
from haystack_integrations.components.generators.ollama import OllamaGenerator

# define constatnt for the document store
QDRANT_URL = "http://localhost:6333"
OLLAMA_URL = "http://localhost:11434"
COLLECTION_NAME = "Document"
EMBEDDING_MODEL = "nomic-embed-text"
EMBEDDING_DIM = 768
CHUNK_SIZE = 768


def chunk_text(text, chunk_size):
    """
    This function splits the text into chunks of a defined size.
    You can modify the logic to split by sentence, paragraph, or other criteria.
    """
    return [text[i : i + chunk_size] for i in range(0, len(text), chunk_size)]


def create_collection():
    document_store = QdrantDocumentStore(
        url=QDRANT_URL,
        return_embedding=True,
        wait_result_from_api=True,
        index=COLLECTION_NAME,
        embedding_dim=EMBEDDING_DIM,
        recreate_index=True,
        hnsw_config={"m": 16, "ef_construct": 128},
    )

    embedder = OllamaDocumentEmbedder(
        model=EMBEDDING_MODEL, url=OLLAMA_URL
    )  # This is the defaulted model and URL

    cleaner = DocumentCleaner()
    splitter = DocumentSplitter()
    file_converter = PyPDFToDocument()
    writer = DocumentWriter(
        document_store=document_store, policy=DuplicatePolicy.OVERWRITE
    )

    indexing_pipeline = Pipeline()

    # Add components to pipeline
    indexing_pipeline.add_component("embedder", embedder)
    indexing_pipeline.add_component("converter", file_converter)
    indexing_pipeline.add_component("cleaner", cleaner)
    indexing_pipeline.add_component("splitter", splitter)
    indexing_pipeline.add_component("writer", writer)

    # Connect components in pipeline
    indexing_pipeline.connect("converter", "cleaner")
    indexing_pipeline.connect("cleaner", "splitter")
    indexing_pipeline.connect("splitter", "embedder")
    indexing_pipeline.connect("embedder", "writer")

    # Run Pipeline
    indexing_pipeline.run({"converter": {"sources": ["pdf/ali.pdf"]}})


def query_documents(query, streaming_callback):
    # remove + from query param
    query = query.replace("+", " ")
    # Initialize the document store
    document_store = QdrantDocumentStore(
        url=QDRANT_URL,
        return_embedding=True,
        wait_result_from_api=True,
        index=COLLECTION_NAME,
        embedding_dim=EMBEDDING_DIM,
    )

    # Define the template for prompt generation
    template = """
    You must answer STRICTLY from the provided Context.
    - Do NOT infer, speculate, or deduce information that is not explicitly stated.
    - Do NOT use meta-phrases like "the text" "the text/context says", "according to", "not mentioned", "it implies", "it suggests".

    Context:
    {% for document in documents %}
        {{ document.content }}
    {% endfor %}

    Question: {{ query }}?
    """

    # generator = Generator(streaming_callback=lambda chunk: print(chunk.content, end="", flush=True))
    generator = OllamaGenerator(
        model="llama3.2",
        url="http://localhost:11434",
        streaming_callback=streaming_callback,
    )
    # streaming_callback=lambda chunk: print(chunk.content, end="", flush=True),
    pipe = Pipeline()

    pipe.add_component(
        "text_embedder", OllamaTextEmbedder(model=EMBEDDING_MODEL, url=OLLAMA_URL)
    )
    pipe.add_component(
        "retriever", QdrantEmbeddingRetriever(document_store=document_store)
    )
    pipe.add_component("prompt_builder", PromptBuilder(template=template))
    pipe.add_component("llm", generator)
    pipe.connect("text_embedder.embedding", "retriever.query_embedding")

    pipe.connect("retriever", "prompt_builder.documents")
    pipe.connect("prompt_builder", "llm")
    # Run the pipeline for querying

    response = pipe.run(
        {"prompt_builder": {"query": query}, "text_embedder": {"text": query}}
    )

    # Return the LLM's response
    return response["llm"]["replies"]
