mod columns;
mod descricoes;

pub use columns::{
    MyColumn,
    Side::{self, Left, Middle, Right},
    coluna,
};
pub(crate) use descricoes::descricao_do_cst;
pub use descricoes::{
    descricao_da_natureza_da_bc_dos_creditos, descricao_da_origem, descricao_do_mes,
    descricao_do_tipo_de_credito, descricao_do_tipo_de_operacao,
};
