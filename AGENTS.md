# AGENTS.md

Instruções para agentes de IA neste repositório. O agente cuida da entrega
inteira: da alteração no código até a versão instalável no PyPI. O usuário diz o
que quer mudar e só é chamado nas decisões listadas em [Quando perguntar](#quando-perguntar).

## Princípios

- Reduza complexidade. Prefira mudanças pequenas e ligadas ao pedido.
- É público o que `src/finlogic/__init__.py` exporta, com as assinaturas, colunas
  e valores retornados.
- Os dados vêm do repositório `finlogic-data`. Problema nos dados se corrige lá.
  A biblioteca lê `accounts.parquet` e `companies.parquet` da Release mais recente.
- Toda conta usada em indicador é identificada por código **e** nome, porque bancos
  e seguradoras têm outros planos de contas. Nunca use contas criadas pelas
  empresas (`is_standard` falso) em cálculos.
- Valor que não se aplica ou não pode ser calculado é nulo, nunca zero.
- Funções públicas devolvem tabelas Polars. Prefira deixar o usuário filtrar com
  Polars a criar parâmetros.
- README, CHANGELOG e docstrings ficam em inglês; mensagens de commit, em
  português, no formato `tipo: descrição` (`fix`, `feat`, `docs`, `ci`...).
- Valores esperados nos testes só mudam com autorização do usuário. Se
  divergirem, mostre o valor antigo, o novo e a causa.

## Esteira

### 1. Começar

Rode `git fetch` e confira se a `main` local está atualizada com `origin/main`
antes de alterar qualquer arquivo. Depois, `uv sync`.

### 2. Alterar e verificar

Correção de bug vem com um teste que falhava antes dela. Tudo deve passar no
projeto inteiro:

```sh
uv run ruff format
uv run ruff check
uv run ty check
uv run pytest
```

`tests/test_api.py` usa os dados publicados; os outros testes não usam a rede. Para
testar com dados ainda não publicados, aponte `FINLOGIC_CACHE_DIR` para a pasta
gerada pelo `finlogic-data`. O `uv.lock` não é
versionado, para que o CI teste sempre as versões que o usuário recebe.

### 3. Preparar a versão

Enquanto a versão for `0.x`:

- `patch`: correções e adições compatíveis;
- `minor`: qualquer mudança que exija ajuste de quem usa a biblioteca ou altere
  valores que ela calcula.

```sh
uv version --bump patch
```

Escreva no topo do `CHANGELOG.md` uma seção `## X.Y.Z` do ponto de vista de quem
usa a biblioteca. Ela vira o texto da Release no GitHub.

### 4. Publicar

```sh
git commit -am "release: X.Y.Z"
git tag -a vX.Y.Z -m "FinLogic X.Y.Z"
git push --follow-tags
```

A tag precisa ser anotada, ou o `--follow-tags` não a envia. Ela dispara
`.github/workflows/release.yml`, que confere tag, versão e notas, roda o CI,
testa o pacote gerado, publica no PyPI e cria a Release.

### 5. Confirmar

A entrega só termina quando a versão nova funciona a partir do PyPI:

```sh
gh run list --workflow release.yml --limit 1
gh run watch ID --exit-status
uv run --isolated --no-project --refresh --with finlogic==X.Y.Z \
  python -c "import finlogic as fl; fl.indicators()"
```

Se o workflow falhar por instabilidade, use `gh run rerun ID --failed`. Se for
preciso corrigir o código, publique uma versão `patch` nova: não mova nem recrie
uma tag enviada, porque o PyPI não aceita a mesma versão duas vezes.

## Quando perguntar

Publique sem pedir confirmação quando o usuário tiver pedido a mudança, ela for
`patch` e todas as verificações passarem. Pergunte antes de:

- publicar uma versão `minor` ou `major`;
- alterar valores esperados nos testes;
- adicionar dependência ou aumentar a versão mínima do Python;
- remover uma versão do PyPI, apagar tag ou reescrever o histórico.

## Configuração única

No PyPI, em
[Publishing](https://pypi.org/manage/project/finlogic/settings/publishing/),
cadastre um publisher do GitHub: owner `crdcj`, repositório `FinLogic`, workflow
`release.yml`, environment `pypi`.
