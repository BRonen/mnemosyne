# Bundled tokenizer

These are the tokenizer assets from [BAAI/bge-small-en-v1.5](https://huggingface.co/BAAI/bge-small-en-v1.5),
retrieved on 2026-12-09. They are bundled to avoid network downloads during Worker requests.
The model card identifies the model license as MIT; see `LICENSE`.

SHA-256 checksums:

```
d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66  tokenizer.json
9261e7d79b44c8195c1cada2b453e55b00aeb81e907a6664974b4d7776172ab3  tokenizer_config.json
```

Upstream URLs:

- https://huggingface.co/BAAI/bge-small-en-v1.5/resolve/main/tokenizer.json
- https://huggingface.co/BAAI/bge-small-en-v1.5/resolve/main/tokenizer_config.json

Changing these assets changes passage boundaries. Finish or explicitly restart
pending jobs and reindex deliberately when updating the tokenizer/chunker.
