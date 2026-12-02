# Publicação do MkDocs

Os textos ficam em `docs/`. O arquivo `mkdocs.yml` define o menu e o tema Material.
O build gera o site na pasta `site/`, que é ignorada pelo Git.

## Validar a documentação

Na pasta do projeto:

```bash
uv run --no-project --with-requirements requirements-docs.txt mkdocs build --strict
```

O comando verifica o build em modo estrito. Antes da publicação, conferimos os
textos e os links e integramos as alterações por pull request.

## Publicar no GitHub Pages

Com a `main` atualizada e sem alterações locais pendentes:

```bash
uv run --no-project --with-requirements requirements-docs.txt mkdocs gh-deploy --strict
```

Esse comando gera o site e envia os arquivos para a branch `gh-pages`.

Na primeira publicação, a configuração no GitHub é feita em
**Settings → Pages → Deploy from a branch**, selecionando `gh-pages` e `/ (root)`.

Endereço da documentação:

[https://bfontanayasmin.github.io/projeto-ed-final/](https://bfontanayasmin.github.io/projeto-ed-final/)

Após publicar, abrimos o site e conferimos o menu, o fluxograma e as páginas.
O GitHub Pages pode levar alguns minutos para disponibilizar a atualização.

## Documentação e dashboard

O GitHub Pages hospeda a documentação. O dashboard é executado pelo Streamlit,
no ambiente Docker, e fica em `http://localhost:8501`. A publicação do MkDocs
não publica o dashboard nem os serviços da pipeline.

[Documentação oficial do MkDocs](https://www.mkdocs.org/user-guide/deploying-your-docs/).
