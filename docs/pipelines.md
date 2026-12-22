# Pipelines

Un pipeline es la lista reproducible de operaciones aplicadas a un conjunto de datos. Se guarda en JSON,
se vuelve a ejecutar sobre los mismos datos u otros, y sirve de base para generar código.

## Formato (versión 2)

```json
{
  "format": "databroom-pipeline",
  "version": 2,
  "databroom_version": "0.6.0",
  "datasets": {
    "clients": {"path": "clients.csv", "file_type": "csv", "read_options": {}}
  },
  "steps": [
    {"function": "normalize_keys", "args": [], "kwargs": {"columns": ["client_id"]}},
    {"function": "join", "args": [], "kwargs": {"other": "clients", "on": ["client_id"], "validate": "m:1"}},
    {"function": "validate", "args": [], "kwargs": {
      "checks": [{"type": "unique", "columns": ["loan_id"]}], "mode": "summary", "output": "report"}}
  ]
}
```

- `steps`: cada paso conserva la estructura de la versión 1 (`function`, `args`, `kwargs`). Los
  parámetros son JSON: condiciones y fórmulas como texto o DSL, y otros conjuntos de datos por alias.
- `comment` (opcional, desde 1.0.1): descripción del paso en Markdown. Ver
  [Comentarios de los pasos](#comentarios-de-los-pasos-101).
- `datasets`: origen de los conjuntos usados por alias (cruces, concatenaciones, conciliaciones,
  integridad referencial). Las rutas relativas se resuelven desde la carpeta del archivo de pipeline.
  Los datasets producidos por los pasos (`output=...`) no se guardan: se recrean al ejecutar.

- Un paso `custom_function` lleva el código de una función de Python escrita por un usuario. Un pipeline así no se
  ejecuta hasta que lo autorizas, con `trust_code=True` o `--trust-code`. Un paso `macro` lleva varios pasos en uno y
  no necesita permiso. Las versiones anteriores a la que incluye estas operaciones indican que no están disponibles.
  Ver [custom-operations.md](custom-operations.md).

## Compatibilidad con versiones anteriores

Los pipelines de databroom <= 0.4 son una lista de pasos. Se cargan y ejecutan sin cambios: `migrate()`
los convierte en memoria a la versión 2. Los identificadores y parámetros de las 15 operaciones
originales no han cambiado. Un renombre futuro se registraría en `registry.LEGACY_ALIASES`.

Desde 1.0 esto es una garantía ([compatibility.md](compatibility.md)): cada versión 1.x lee los pipelines de todas las
anteriores y da el mismo resultado. `tests/fixtures/pipelines/` guarda, para cada versión desde 0.5.0, los pipelines
que esa versión guardó (limpieza, catálogo, combinación con otro dataset, validación y, desde 0.9.2, una función propia
y una macro) y el resultado que dio con pandas y con polars; `tests/core/test_old_pipelines.py` los ejecuta con la
versión actual. Los escribe `tools/pipeline_fixtures.py`, que instala cada tag en un entorno desechable; al publicar
una versión se añade su tag a la lista `TAGS` y se ejecuta de nuevo (solo escribe los que faltan).

## Uso

```python
from databroom import Broom

broom = Broom.from_file("loans.csv").add_dataset("clients", "clients.csv")
broom.normalize_keys(["client_id"]).join("clients", on=["client_id"], validate="m:1")
broom.save_pipeline("pipeline.json")

other = Broom.from_file("loans_2025.csv")
other.run_pipeline(path="pipeline.json")          # recarga clients.csv desde el pipeline
other.add_dataset("clients", "clients_2025.csv")   # o regístralo antes para usar otro archivo
```

```bash
databroom clean loans.csv --dataset clients=clients.csv \
  --step 'normalize_keys={"columns": ["client_id"]}' \
  --step 'join={"other": "clients", "on": ["client_id"], "validate": "m:1"}' \
  --pipeline-file pipeline.json -o clean.csv
databroom run loans_2025.csv pipeline.json --dataset clients=clients_2025.csv -o clean_2025.csv -c script.sql -l sql
```

En Databroom GUI: **Importar → Pipeline…** aplica un pipeline del proyecto o de un archivo al dataset abierto; los
datasets que necesite son los del proyecto.

## Historial, trazabilidad y reversibilidad

- Cada paso queda en el historial con sus parámetros normalizados, la hora, la forma antes y después,
  el porcentaje de faltantes y el esquema (columnas y tipos) antes y después. Algunas operaciones
  también registran detalles que dependen de los datos (por ejemplo, las categorías de `one_hot`).
  El esquema y los detalles se usan para generar el código y no se guardan en el JSON.
- `step_back()` deshace el último paso, también los datasets que produjo. `reset()` vuelve a los datos
  originales.
- Los parámetros se validan antes de ejecutar: un error no modifica los datos ni el historial.

### Estados anteriores y memoria (0.9.1)

```python
antes = broom.at(3)          # otro Broom con el estado tras los 3 primeros pasos; broom no cambia
broom.rewind(3)              # vuelve a ese estado y olvida los pasos posteriores
broom.limit_states(200)      # como mucho 200 MB para los estados anteriores (None: sin límite)
```

- Los estados comparten la memoria de las columnas que un paso no cambia: siempre con polars y, con pandas,
  desde la versión 3. Con pandas < 3 cada estado es una copia completa.
- Por defecto se conservan todos los estados. Con `limit_states`, al superar el límite se liberan los más
  antiguos. Los datos originales y el estado actual se conservan siempre y no cuentan para el límite.
- Volver a un estado liberado ejecuta otra vez sus pasos desde el estado conservado más cercano, con los
  datasets que había cuando se ejecutó cada paso. El resultado es el mismo; solo tarda más.
- Con un límite no se debe modificar en el sitio el DataFrame de `get_df()`: ese cambio no es un paso y no se
  puede repetir. Si al repetir un paso cambian la forma o el esquema del resultado, se produce un `ValueError`
  y el historial no se modifica.

## Editar el historial y reanudar la ejecución (0.8)

Las interfaces que guardan los pasos fuera de un `Broom` (por ejemplo, Databroom GUI, que los guarda en el
manifiesto del proyecto) trabajan sobre la lista de pasos con estas funciones:

- `databroom.core.history`: `insert_step`, `replace_step`, `move_step`, `set_enabled`, `remove_step` y
  `truncate`. Nunca modifican la lista recibida: devuelven un `HistoryChange` con la lista nueva y
  `first_affected`, el primer paso cuyo resultado puede cambiar. Los estados tras `steps[:first_affected]`
  siguen siendo válidos. `first_difference(antes, después)` calcula ese índice para dos listas cualesquiera.
  Un paso puede llevar claves propias de la interfaz (un id, una etiqueta): se conservan y no se comparan.
- `run_steps(broom, steps, start=k)` reanuda desde un estado ya calculado (el que deja `steps[:k]`), sin
  volver a ejecutar desde la fuente. Los pasos con `"enabled": false` se conservan pero no se ejecutan.
- `check_steps(datos, steps, start=0, sample_rows=1000)` ejecuta los pasos sobre una copia de las primeras
  filas e informa, paso a paso, `ok`, `error` (con el mensaje), `disabled` o `not_run`, junto con las
  columnas y tipos que deja cada uno. Se detiene en el primer error, igual que `run_steps`; los pasos que
  fallan solo se informan, nunca se borran. Con `sample_rows=None` usa todas las filas; sobre una muestra, un
  paso que depende de los valores puede comportarse distinto con los datos completos (`sampled`).

```python
from databroom import Broom
from databroom.core import history
from databroom.core.execution import check_steps, run_steps

steps = [...]                                        # pasos del pipeline v2
change = history.move_step(steps, 3, 1)
report = check_steps(Broom.from_file("ventas.csv"), change.steps)
if report.ok:
    kept = run_steps(Broom.from_file("ventas.csv"), steps, until=change.first_affected)
    state = run_steps(kept, change.steps, start=change.first_affected)
```

## Ediciones manuales (`edit_cells`, 0.8)

`edit_cells` guarda correcciones puntuales como un paso más del pipeline. Cada cambio es
`{"row": posición, "column": nombre, "old": valor anterior, "new": valor nuevo}`: `row` es la posición
(desde 0) en los datos que recibe el paso y `old` el valor que tenía la celda al editarla. Si al volver a
ejecutar el paso la celda ya no tiene `old` (se cambió un paso anterior o el archivo de origen), el paso se
detiene con un error en lugar de cambiar la celda equivocada. Los valores conservan el tipo de la columna
(números, `true`/`false`, fechas en texto ISO, texto) y `null` vacía la celda; en pandas, una columna entera
que recibe un vacío pasa a decimal, como al leer un CSV con blancos.

```json
{"function": "edit_cells", "args": [], "kwargs": {"edits": [
  {"row": 2, "column": "balance", "old": null, "new": 1800.0},
  {"row": 4, "column": "status", "old": "X", "new": "A"}
]}}
```

Se exporta a Broom, pandas, polars y R (el código generado repite la comprobación de `old`); no se traduce a
T-SQL, porque una tabla SQL no tiene un orden de filas estable. Para las interfaces, `databroom.core.ops.editing`
ofrece `cell_value(df, fila, columna)`, que devuelve el valor exacto de una celda como escalar JSON (para
`old`), y `parse_cell_text(df, columna, texto)`, que convierte lo que el usuario escribe o pega al tipo de la
columna (texto vacío = vacío; números con punto decimal; `true/false`, `sí/no`, `1/0`; fechas ISO) o lanza un
error con un mensaje para el usuario. `cell_parser(df, columna)` devuelve esa conversión para muchos valores de
una columna (lee el tipo una sola vez; su atributo `category` es el tipo de la columna).

## Filas eliminadas a mano (`remove_rows`, 1.0.1)

`remove_rows` elimina las filas que indiques por su posición, desde 0, en los datos que recibe el paso. Cada elemento de
`rows` es una posición o un rango `[primera, última]`, con ambas incluidas:

```json
{"function": "remove_rows", "args": [], "kwargs": {"rows": [3, [10, 19]]}}
```

- Las posiciones se guardan ordenadas y unidas: `[5, 3, 4]` queda como `[[3, 5]]`.
- Solo se guardan las posiciones. Si cambia un paso anterior o el archivo, se eliminan las filas que estén en ellas,
  aunque sean otras. Cuando una condición describe las filas, `filter_rows` es más seguro.
- Una posición que no existe detiene el paso, también en el código generado.
- Se exporta a Broom, pandas, polars, R y T-SQL. En T-SQL la posición depende del `ORDER BY` de la carga: indica la
  columna que da el orden original, como avisa el propio script.
- `check_steps` y `preview_step` prueban los pasos con las primeras filas: de `remove_rows` y `edit_cells` solo prueban
  las posiciones que están entre ellas.

## Comentarios de los pasos (1.0.1)

Un paso puede llevar un `comment`: por qué está ahí, en Markdown.

```json
{"function": "filter_rows", "args": [], "kwargs": {"where": "importe > 0"},
 "comment": "Los importes negativos son **devoluciones**: se tratan aparte."}
```

- No cambia lo que hace el paso ni obliga a ejecutarlo de nuevo (`databroom.core.history` no lo tiene en cuenta).
  `run_steps`, `run_pipeline` y `save_pipeline` lo conservan. Uno en blanco no se guarda.
- El código generado lo escribe encima del código del paso, como líneas de comentario del lenguaje: nada de su texto
  puede ejecutarse. En Broom y en R, donde los pasos van encadenados, un paso con comentario es una sentencia aparte.
- En los notebooks (`render_notebook`) es una celda Markdown propia, entre el título del paso y su código.
- Las versiones anteriores leen el pipeline y lo ignoran.

## Snapshots de entradas secundarias (0.8)

`join`, `concat` y `reconcile` reciben otros datasets por alias. Cuando esa entrada es el resultado de
otros pasos (otro dataset de un proyecto de la GUI, por ejemplo), se congela en un **snapshot**: un
archivo Parquet con su SHA-256, su forma y su esquema (`databroom.core.snapshots`).

```python
from databroom.core.snapshots import write_snapshot, load_snapshot
from databroom.core.execution import run_steps

info = write_snapshot(clientes_df, "snapshots/clientes.parquet")  # SnapshotInfo: path, sha256, rows, columns, schema
broom.add_dataset("clientes", info.path, sha256=info.sha256)       # se comprueba el hash al cargar
run_steps(broom, pasos, datasets={"clientes": info})               # registra los alias antes de ejecutar
```

- `write_snapshot(df, ruta)` escribe primero en un archivo temporal de la misma carpeta y lo mueve a su sitio:
  un fallo nunca deja un snapshot a medias. Las columnas que mezclan tipos se guardan como texto.
- `load_snapshot(ruta, sha256=None, engine=None)` y `verify_snapshot(ruta, sha256)` lanzan `SnapshotError`
  si el archivo falta, no se puede leer o ya no es el que se registró.
- Una fuente de la sección `datasets` puede llevar `"sha256"`: al cargar el pipeline se comprueba y, si el
  archivo cambió, se detiene con un error (`OperationError`) antes de ejecutar ningún paso. Las fuentes sin
  `sha256` se comportan como antes.

```json
"datasets": {"clientes": {"path": "clientes.parquet", "file_type": "parquet", "read_options": {},
                          "sha256": "9f2c…"}}
```

- `run_steps(..., datasets={alias: valor})` / `register_datasets(broom, datasets)` aceptan un DataFrame,
  una ruta, un `SnapshotInfo` o una fuente `{"path", "file_type", "read_options", "sha256"}`. Los alias
  registrados siguen disponibles tras `step_back`, y `check_steps` / `preview_step` los usan.
- El código generado lee el snapshot como cualquier otra fuente Parquet; no repite la comprobación del hash.

## Leer los archivos de una carpeta (1.0.1)

```python
from databroom.core.folders import read_folder, scan_folder

encontrados = scan_folder("ventas", recursive=True)          # no abre ningún archivo
[archivo.relative_path for archivo in encontrados.files]     # ['clientes.xlsx', '2025/enero.csv', '2025/marzo.csv']

carga = read_folder("ventas", recursive=True,
                    options={"csv": {"sep": ";"}, "excel": {"sheet_name": "Datos"}},    # todos los de cada tipo
                    file_options={"2025/marzo.csv": {"sep": ",", "encoding": "latin-1"}})   # solo ese archivo
carga.brooms["2025/marzo.csv"].clean_columns()
```

- `scan_folder` da los archivos que Databroom sabe leer, por su extensión, con su ruta, tipo, tamaño y fecha.
  `file_types=["csv", "excel"]` deja solo unos tipos (`csv` es todo el texto delimitado) y `pattern="ventas_*.csv"`
  solo unos nombres. No incluye los archivos ocultos ni los `~$…` que Excel crea al abrir un libro.
- En un árbol grande, `limit` y `stop` terminan la búsqueda antes (`truncated`): las carpetas más cercanas a la
  inicial se miran primero. `unreadable` nombra las subcarpetas que no se pueden listar.
- `read_folder` lee cada archivo en su propio `Broom`: `brooms` va por la ruta relativa. Con
  `files=["clientes.xlsx", "2025/enero.csv"]` (o archivos de `scan_folder`) lee solo esos.
- `options` es la configuración de todos los archivos de un tipo. `file_options` la completa o la cambia para uno.
  Admiten lo mismo que `Broom.from_file`, también `nrows`, `take`, `seed` y `engine`. Una opción de un tipo que no
  existe, o de un archivo que no se lee, es un error.
- Un archivo que no se puede leer detiene la lectura con un error que lo nombra. Con `errors="collect"` se leen los
  demás y el error queda en `errors`.
- Los pickle solo se leen con `options={"pickle": {"trust_pickle": True}}`.

## Trabajar con una parte de las filas (0.9.1)

```python
from databroom.core.broom import Broom
from databroom.core.file_io import count_rows

count_rows("ventas.csv", sep=";")                   # filas sin cargar el archivo, o None si no se puede saber
primeras = Broom.from_file("ventas.csv", sep=";", nrows=100_000)
ultimas = Broom.from_file("ventas.csv", sep=";", nrows=100_000, take="last")
al_azar = Broom.from_file("ventas.csv", sep=";", nrows=100_000, take="random", seed=7)
```

- `nrows` da exactamente ese número de filas en todos los tipos de archivo y con los dos motores: las primeras, las
  últimas o unas al azar (`take`), siempre en el orden del archivo. La misma semilla (`seed`) da las mismas filas
  del mismo archivo.
- Las primeras se leen sin recorrer el resto (salvo en una lista JSON). Para las últimas y las aleatorias hay que
  recorrer el archivo entero: polars lo hace sin guardarlo en memoria y pandas lo carga antes de recortarlo.
- `count_rows` acepta las mismas opciones de lectura. Recorre el texto delimitado y el JSON por líneas, y usa los
  metadatos de Parquet y el tamaño que declara la hoja de Excel. Devuelve `None` con una lista JSON, o si la hoja
  declara la altura máxima del formato.
- Las líneas en blanco de un CSV cuentan como filas, igual que las lee polars; pandas las omite.
- Los pasos preparados con una parte de los datos pueden dar otras columnas o fallar con todos: los tipos, las
  categorías y las columnas vacías dependen de las filas leídas. Para el resultado definitivo se ejecutan con
  `run_steps` sobre el archivo completo, y el código se genera con ese historial.

## Perfil de los datos (0.9.1)

`databroom.core.profiling.profile_data(datos, top=5)` resume un `Broom` o un DataFrame sin cambiarlo. Lee
**todas** las filas (nunca una muestra) y da lo mismo con pandas y con polars:

```python
from databroom.core.profiling import profile_data

perfil = profile_data(broom)      # DataProfile
perfil.rows, perfil.duplicate_rows, perfil.missing_percent, perfil.memory_bytes
for columna in perfil.columns:    # ColumnProfile
    print(columna.name, columna.dtype, columna.category, columna.missing, columna.unique)
perfil.to_dict()                  # valores JSON, para interfaces
```

- Números: `min`, `max` y `mean`. Fechas: `min` y `max` en texto ISO. El resto: `top`, los valores más
  frecuentes con su número de apariciones (a igual número, el que aparece primero).
- Nulo y NaN cuentan como faltantes; `unique` no los incluye. Una fila es duplicada si es igual a una anterior.
- `unique` y `duplicate_rows` son `None` si los valores no se pueden comparar (listas, por ejemplo).
- Distribuciones, correlaciones y valores atípicos quedan fuera.

## Archivos pickle e índices guardados (0.9.2)

Leer un pickle puede ejecutar código, así que siempre hace falta decirlo: `trust_pickle=True` o `--trust-pickle`.
Para no volver a abrirlo, se puede convertir una vez a Parquet:

```bash
databroom convert ventas.pkl --trust-pickle     # escribe ventas.parquet
```

- **El índice es una columna más.** pandas guarda el índice en los pickle y en los Parquet, pero las operaciones
  trabajan con columnas y los archivos se escriben sin él. Al leer, lo que contiene pasa a las últimas columnas, con
  su nombre (`index` si no tiene). Los números de fila no son datos y se descartan. En un Parquet, pandas da las mismas
  columnas que polars.
- Los nombres de columna de varios niveles de un pickle se unen con `_`: `("importe", "sum")` es `importe_sum`.
- Al escribir Parquet, una columna con valores que no pueden ir juntos (números y textos) se guarda como texto.
  `databroom.core.file_io.mixed_columns(tabla)` dice cuáles son.
- El código en Databroom, pandas y polars lee el pickle igual que el motor. R no puede: la generación lo dice, y con
  `strict=False` el script se detiene en esa línea.

## Seguridad

- Las expresiones nunca se evalúan con `eval` / `exec`.
- Un pipeline no puede cargar archivos pickle: hay que registrarlos explícitamente con
  `add_dataset(alias, ruta, trust_pickle=True)`. `trust_pickle` nunca se guarda en el JSON.
