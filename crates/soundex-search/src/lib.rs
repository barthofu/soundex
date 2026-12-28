use std::path::Path;

use serde::{Deserialize, Serialize};
use tantivy::collector::TopDocs;
use tantivy::query::{BooleanQuery, Occur, Query, QueryParser, TermQuery};
use tantivy::schema::{FAST, IndexRecordOption, STORED, STRING, Schema, TEXT, Value};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term, doc};
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchHit {
    pub id: String,
    pub entity_type: String,
    pub title: String,
    pub artist: Option<String>,
    pub album: Option<String>,
    pub isrc: Option<String>,
    pub popularity: f64,
    pub score: f32,
}

pub struct SearchEngine {
    index: Index,
    reader: IndexReader,
    f_id: tantivy::schema::Field,
    f_type: tantivy::schema::Field,
    f_title: tantivy::schema::Field,
    f_artist: tantivy::schema::Field,
    f_album: tantivy::schema::Field,
    f_isrc: tantivy::schema::Field,
    f_popularity: tantivy::schema::Field,
}

impl SearchEngine {
    fn build_schema() -> (
        Schema,
        tantivy::schema::Field,
        tantivy::schema::Field,
        tantivy::schema::Field,
        tantivy::schema::Field,
        tantivy::schema::Field,
        tantivy::schema::Field,
        tantivy::schema::Field,
    ) {
        let mut builder = Schema::builder();
        let f_id = builder.add_text_field("id", STRING | STORED);
        let f_type = builder.add_text_field("entity_type", STRING | STORED);
        let f_title = builder.add_text_field("title", TEXT | STORED);
        let f_artist = builder.add_text_field("artist", TEXT | STORED);
        let f_album = builder.add_text_field("album", TEXT | STORED);
        let f_isrc = builder.add_text_field("isrc", STRING | STORED);
        let f_popularity = builder.add_f64_field("popularity", FAST | STORED);
        (
            builder.build(),
            f_id,
            f_type,
            f_title,
            f_artist,
            f_album,
            f_isrc,
            f_popularity,
        )
    }

    pub fn open_or_create(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        std::fs::create_dir_all(path.as_ref())?;
        let (schema, f_id, f_type, f_title, f_artist, f_album, f_isrc, f_popularity) =
            Self::build_schema();
        let index = Index::open_or_create(
            tantivy::directory::MmapDirectory::open(path.as_ref())?,
            schema,
        )?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::OnCommitWithDelay)
            .try_into()?;
        Ok(Self {
            index,
            reader,
            f_id,
            f_type,
            f_title,
            f_artist,
            f_album,
            f_isrc,
            f_popularity,
        })
    }

    pub fn open_in_ram() -> anyhow::Result<Self> {
        let (schema, f_id, f_type, f_title, f_artist, f_album, f_isrc, f_popularity) =
            Self::build_schema();
        let index = Index::create_in_ram(schema);
        let reader = index.reader()?;
        Ok(Self {
            index,
            reader,
            f_id,
            f_type,
            f_title,
            f_artist,
            f_album,
            f_isrc,
            f_popularity,
        })
    }

    pub fn writer(&self, heap_bytes: usize) -> anyhow::Result<IndexWriter> {
        Ok(self.index.writer(heap_bytes)?)
    }

    pub fn index_hit(&self, writer: &IndexWriter, hit: &SearchHit) -> anyhow::Result<()> {
        writer.delete_term(Term::from_field_text(self.f_id, hit.id.as_str()));
        let mut document = doc!(
            self.f_id => hit.id.as_str(),
            self.f_type => hit.entity_type.as_str(),
            self.f_title => hit.title.as_str(),
            self.f_popularity => hit.popularity,
        );
        if let Some(artist) = &hit.artist {
            document.add_text(self.f_artist, artist);
        }
        if let Some(album) = &hit.album {
            document.add_text(self.f_album, album);
        }
        if let Some(isrc) = &hit.isrc {
            document.add_text(self.f_isrc, isrc);
        }
        writer.add_document(document)?;
        Ok(())
    }

    pub fn reload(&self) -> anyhow::Result<()> {
        self.reader.reload()?;
        Ok(())
    }

    pub fn search(
        &self,
        query_str: &str,
        entity_type: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<SearchHit>> {
        let searcher = self.reader.searcher();
        let parser = QueryParser::for_index(
            &self.index,
            vec![self.f_title, self.f_artist, self.f_album, self.f_isrc],
        );
        let text_query = parser.parse_query(query_str)?;
        let query: Box<dyn Query> = match entity_type {
            Some(kind) if !kind.is_empty() && kind != "all" => {
                let type_query = TermQuery::new(
                    Term::from_field_text(self.f_type, kind),
                    IndexRecordOption::Basic,
                );
                Box::new(BooleanQuery::new(vec![
                    (Occur::Must, text_query),
                    (Occur::Must, Box::new(type_query)),
                ]))
            }
            _ => text_query,
        };
        let top_docs = searcher.search(&query, &TopDocs::with_limit(limit))?;

        let mut results = Vec::with_capacity(top_docs.len());
        for (score, doc_addr) in top_docs {
            let retrieved: TantivyDocument = searcher.doc(doc_addr)?;
            let get_str = |field| {
                retrieved
                    .get_first(field)
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string)
            };
            let popularity = retrieved
                .get_first(self.f_popularity)
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);

            results.push(SearchHit {
                id: get_str(self.f_id).unwrap_or_default(),
                entity_type: get_str(self.f_type).unwrap_or_default(),
                title: get_str(self.f_title).unwrap_or_default(),
                artist: get_str(self.f_artist),
                album: get_str(self.f_album),
                isrc: get_str(self.f_isrc),
                popularity,
                score,
            });
        }

        // Boost ranking slightly with popularity while preserving text relevance
        results.sort_by(|a, b| {
            let sa = a.score * (1.0 + (a.popularity.max(0.0) as f32).ln_1p() * 0.15);
            let sb = b.score * (1.0 + (b.popularity.max(0.0) as f32).ln_1p() * 0.15);
            sb.total_cmp(&sa)
        });

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexes_and_searches_tracks() -> anyhow::Result<()> {
        let engine = SearchEngine::open_in_ram()?;
        let mut writer = engine.writer(15_000_000)?;
        engine.index_hit(
            &writer,
            &SearchHit {
                id: "01900000-0000-7000-8000-000000000001".into(),
                entity_type: "track".into(),
                title: "Spanish Air".into(),
                artist: Some("Slowdive".into()),
                album: Some("Just for a Day".into()),
                isrc: Some("GBBKS9100012".into()),
                popularity: 1200.0,
                score: 0.0,
            },
        )?;
        writer.commit()?;
        engine.reload()?;

        let hits = engine.search("Slowdive Spanish", Some("track"), 10)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].title, "Spanish Air");
        assert!(engine.search("Slowdive", Some("artist"), 10)?.is_empty());
        Ok(())
    }
}
