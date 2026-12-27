use pathfinding::prelude::{Matrix, MatrixFormatError, kuhn_munkres_min};

use crate::{JoinError, JoinResult};

/**
Pareia os valores de duas listas pelo algoritmo de Kuhn-Munkres (Húngaro),
que resolve de forma ótima o problema de atribuição de custo mínimo.

Devolve os pares `(índice em efd, índice em nfe)`, ordenados pelo índice da EFD.
São `min(efd.len(), nfe.len())` pares: os itens excedentes da lista maior ficam sem par.

A biblioteca [PathFinding](https://docs.rs/pathfinding) exige que o número de linhas
da matriz não supere o de colunas. Por isso, a lista menor ocupa as linhas.
Com `m <= n` itens, o custo é `O(m² n)`.

```rust
# use join_with_assignments::{munkres_assignments, JoinResult};
# fn main() -> JoinResult<()> {
let pares = munkres_assignments(&[30.0, 10.0], &[10.0, 20.0, 30.0])?;
assert_eq!(pares, vec![(0, 2), (1, 0)]);
# Ok(())
# }
```
*/
pub fn munkres_assignments(efd: &[f64], nfe: &[f64]) -> JoinResult<Vec<(usize, usize)>> {
    if efd.is_empty() || nfe.is_empty() {
        return Ok(Vec::new());
    }

    let invertido = efd.len() > nfe.len();
    let (linhas, colunas) = if invertido { (nfe, efd) } else { (efd, nfe) };

    let (_custo_total, atribuicoes) = kuhn_munkres_min(&matriz_de_pesos(linhas, colunas)?);

    let mut pares: Vec<(usize, usize)> = atribuicoes
        .into_iter()
        .enumerate()
        .map(|(linha, coluna)| {
            if invertido {
                (coluna, linha)
            } else {
                (linha, coluna)
            }
        })
        .collect();

    pares.sort_unstable();

    Ok(pares)
}

/// Monta a matriz de pesos, que favorece o pareamento de valores quase iguais.
fn matriz_de_pesos(linhas: &[f64], colunas: &[f64]) -> JoinResult<Matrix<i64>> {
    // Folga igual ao maior valor absoluto das duas listas.
    let folga = linhas
        .iter()
        .chain(colunas)
        .fold(0.0, |maior: f64, valor| maior.max(valor.abs()));

    // Teto de cada peso, para que as somas do algoritmo não estourem o i64.
    let teto = (i64::MAX / 4) as f64 / colunas.len() as f64;

    let mut pesos: Vec<i64> = Vec::with_capacity(linhas.len() * colunas.len());

    for &a in linhas {
        for &b in colunas {
            pesos.push(peso(a, b, folga, teto)?);
        }
    }

    Matrix::from_vec(linhas.len(), colunas.len(), pesos).map_err(|source: MatrixFormatError| {
        JoinError::MatrixCreationError {
            source,
            slice_a_len: linhas.len(),
            slice_b_len: colunas.len(),
        }
    })
}

/// Peso, em centésimos, de parear os valores `a` e `b`.
///
/// Diferenças menores que 1,00 crescem proporcionalmente até a folga;
/// as demais recebem a folga por inteiro.
fn peso(a: f64, b: f64, folga: f64, teto: f64) -> JoinResult<i64> {
    let delta = (a - b).abs();

    let custo = if delta < 1.0 {
        delta * (1.0 + folga)
    } else {
        delta + folga
    };

    let centesimos = (custo * 100.0).round();

    // `as` converteria NaN em 0 (par "perfeito"): valores não finitos são erro.
    if centesimos.is_finite() && centesimos <= teto {
        Ok(centesimos as i64)
    } else {
        Err(JoinError::I64OutOfBounds { value: centesimos })
    }
}

/// Execute os testes com:
/// cargo test -- --show-output tests_munkres
#[cfg(test)]
#[path = "../tests/pareamento/munkres.rs"]
mod tests_munkres;
