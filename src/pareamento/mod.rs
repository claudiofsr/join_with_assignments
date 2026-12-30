/*!
Pareamento EFD × Documentos Fiscais.

Submódulos:
- `conciliacao` — grupos por NCM cuja soma confere (aglutinação/repartição);
- `munkres` — Kuhn-Munkres em centavos + pré-fixação de valores únicos;
- `correlacao` — orquestra documento a documento (Rayon), descarte de ambiguidade;
- `polars_assignments` — pipeline Polars até o DataFrame final.
*/

mod conciliacao;
mod correlacao;
mod munkres;
mod polars_assignments;

pub(crate) use correlacao::{
    GRUPO_BASE_ZERO, GRUPO_ZERO_LC224, NOTA_DO_PAREAMENTO, VALORES_EFD, VALORES_NFE,
    correlacionar_linhas,
};
pub use munkres::{Desempate, munkres_assignments};
pub use polars_assignments::get_dataframe_after_assignments;
