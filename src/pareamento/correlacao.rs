use polars::prelude::*;
use rayon::prelude::*;

use crate::{
    JoinError, JoinResult,
    Side::{Left, Right},
    coluna, munkres_assignments,
};

/// Colunas do DataFrame agrupado por chave com as listas de valores dos itens.
pub(crate) const VALORES_EFD: &str = "Valores dos Itens da Nota Fiscal EFD";
pub(crate) const VALORES_NFE: &str = "Valores dos Itens da Nota Fiscal NFE";

/// Itens de um documento fiscal nas duas origens: números das linhas, valores e NCM.
struct Documento {
    chave: String,
    linhas_efd: Vec<u64>,
    linhas_nfe: Vec<u64>,
    valores_efd: Vec<f64>,
    valores_nfe: Vec<f64>,
    ncms_efd: Vec<Option<String>>,
    ncms_nfe: Vec<Option<String>>,
}

impl Documento {
    /// Pares `(linha da EFD, linha do Documento Fiscal)` escolhidos por Munkres.
    fn parear(&self) -> JoinResult<Vec<(u64, u64)>> {
        if self.linhas_efd.len() != self.valores_efd.len()
            || self.linhas_efd.len() != self.ncms_efd.len()
            || self.linhas_nfe.len() != self.valores_nfe.len()
            || self.linhas_nfe.len() != self.ncms_nfe.len()
        {
            return Err(self.erro("quantidades de linhas, valores e NCM diferentes"));
        }

        // NCM ausente não coincide com nenhum outro.
        let mesmo_ncm = |efd: usize, nfe: usize| {
            self.ncms_efd[efd].is_some() && self.ncms_efd[efd] == self.ncms_nfe[nfe]
        };

        let pares = munkres_assignments(&self.valores_efd, &self.valores_nfe, mesmo_ncm)
            .map_err(|erro| self.erro(&erro.to_string()))?;

        Ok(pares
            .into_iter()
            .map(|(efd, nfe)| (self.linhas_efd[efd], self.linhas_nfe[nfe]))
            .collect())
    }

    fn erro(&self, motivo: &str) -> JoinError {
        JoinError::Other(format!("Pareamento da chave '{}': {motivo}", self.chave))
    }
}

/// Extrai a lista da posição `indice` de uma coluna.
fn extrair_lista<T>(
    listas: &ListChunked,
    indice: usize,
    converter: impl Fn(&Series) -> PolarsResult<Vec<T>>,
) -> JoinResult<Vec<T>> {
    match listas.get_as_series(indice) {
        Some(serie) => Ok(converter(&serie)?),
        None => Err(erro_de_nulo(listas, indice)),
    }
}

/// Como [`extrair_lista`], sem admitir valores nulos dentro da lista.
fn extrair_lista_sem_nulos<T>(
    listas: &ListChunked,
    indice: usize,
    converter: impl Fn(&Series) -> PolarsResult<Vec<Option<T>>>,
) -> JoinResult<Vec<T>> {
    extrair_lista(listas, indice, converter)?
        .into_iter()
        .collect::<Option<Vec<T>>>()
        .ok_or_else(|| erro_de_nulo(listas, indice))
}

fn erro_de_nulo(listas: &ListChunked, indice: usize) -> JoinError {
    let nome = listas.name();
    JoinError::Other(format!("Valor nulo na coluna '{nome}', posição {indice}"))
}

/// Lê, linha a linha, os documentos do DataFrame agrupado por chave.
fn ler_documentos(dataframe: &DataFrame) -> JoinResult<Vec<Documento>> {
    let lista = |nome: &str| -> PolarsResult<&ListChunked> { dataframe.column(nome)?.list() };

    let chaves = dataframe.column(coluna(Left, "chave"))?.str()?;
    let linhas_efd = lista(coluna(Left, "count_lines"))?;
    let linhas_nfe = lista(coluna(Right, "count_lines"))?;
    let valores_efd = lista(VALORES_EFD)?;
    let valores_nfe = lista(VALORES_NFE)?;

    let ncms_efd = lista(coluna(Left, "ncm"))?;
    let ncms_nfe = lista(coluna(Right, "ncm"))?;

    let inteiros = |s: &Series| Ok(s.u64()?.iter().collect());
    let decimais = |s: &Series| Ok(s.f64()?.iter().collect());
    let textos = |s: &Series| Ok(s.str()?.iter().map(|t| t.map(str::to_string)).collect());

    chaves
        .iter()
        .enumerate()
        .map(|(indice, chave)| {
            let chave = chave.ok_or_else(|| JoinError::Other("Chave nula".into()))?;

            Ok(Documento {
                chave: chave.to_string(),
                linhas_efd: extrair_lista_sem_nulos(linhas_efd, indice, inteiros)?,
                linhas_nfe: extrair_lista_sem_nulos(linhas_nfe, indice, inteiros)?,
                valores_efd: extrair_lista_sem_nulos(valores_efd, indice, decimais)?,
                valores_nfe: extrair_lista_sem_nulos(valores_nfe, indice, decimais)?,
                ncms_efd: extrair_lista(ncms_efd, indice, textos)?,
                ncms_nfe: extrair_lista(ncms_nfe, indice, textos)?,
            })
        })
        .collect()
}

/// Correlaciona as linhas da EFD com as dos Documentos Fiscais, chave a chave.
///
/// Os documentos são independentes entre si e pareados em paralelo.
/// Qualquer falha interrompe a execução: nenhum documento é ignorado em silêncio.
///
/// Devolve as colunas: chave (EFD), linha da EFD e linha do Documento Fiscal.
pub(crate) fn correlacionar_linhas(dataframe: &DataFrame) -> JoinResult<DataFrame> {
    let documentos = ler_documentos(dataframe)?;

    let pares: Vec<Vec<(u64, u64)>> = documentos
        .par_iter()
        .map(Documento::parear)
        .collect::<JoinResult<_>>()?;

    let total: usize = pares.iter().map(Vec::len).sum();
    let mut chaves: Vec<&str> = Vec::with_capacity(total);
    let mut linhas_efd: Vec<u64> = Vec::with_capacity(total);
    let mut linhas_nfe: Vec<u64> = Vec::with_capacity(total);

    for (documento, pares_do_documento) in documentos.iter().zip(pares) {
        for (efd, nfe) in pares_do_documento {
            chaves.push(&documento.chave);
            linhas_efd.push(efd);
            linhas_nfe.push(nfe);
        }
    }

    let correlacoes = df! {
        coluna(Left, "chave") => chaves,
        coluna(Left, "count_lines") => linhas_efd,
        coluna(Right, "count_lines") => linhas_nfe,
    }?;

    println!("Correlação entre as linhas da EFD e dos Documentos Fiscais:\n{correlacoes}\n");

    Ok(correlacoes)
}

#[cfg(test)]
#[path = "../tests/pareamento/correlacao.rs"]
mod tests_correlacao;
