// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#[cfg(feature = "enterprise")]
pub mod trigger;

use std::collections::HashMap;

use common_query::AddColumnLocation;
use datatypes::schema::COLUMN_FULLTEXT_CHANGE_OPT_KEY_ENABLE;
use snafu::{ResultExt, ensure};
use sqlparser::ast::{BinaryOperator, Expr, Ident, ObjectNamePart};
use sqlparser::keywords::Keyword;
use sqlparser::parser::IsOptional::Mandatory;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan};

use crate::ast::ColumnOption;
use crate::error::{self, InvalidColumnOptionSnafu, Result, SetFulltextOptionSnafu};
use crate::parser::ParserContext;
use crate::parsers::create_parser::{INVERTED, parse_json2_type_and_options};
use crate::parsers::utils::{
    parse_with_options, validate_column_fulltext_create_option,
    validate_column_skipping_index_create_option,
};
use crate::statements::OptionMap;
use crate::statements::alter::{
    AddColumn, AlterDatabase, AlterDatabaseOperation, AlterTable, AlterTableOperation,
    DropDefaultsOperation, KeyValueOption, RepartitionOperation, SetDefaultsOperation,
    SetIndexOperation, UnsetIndexOperation,
};
use crate::statements::statement::Statement;
use crate::util::{OptionValue, parse_option_string};

impl ParserContext<'_> {
    pub(crate) fn parse_alter(&mut self) -> Result<Statement> {
        let _ = self.parser.expect_keyword(Keyword::ALTER);
        match self.parser.peek_token().token {
            Token::Word(w) => match w.keyword {
                Keyword::DATABASE => self.parse_alter_database().map(Statement::AlterDatabase),
                Keyword::TABLE => self.parse_alter_table().map(Statement::AlterTable),
                #[cfg(feature = "enterprise")]
                Keyword::TRIGGER => {
                    self.parser.next_token();
                    self.parse_alter_trigger()
                }
                _ => self.expected("DATABASE or TABLE after ALTER", self.parser.peek_token()),
            },
            unexpected => self.unsupported(unexpected.to_string()),
        }
    }

    fn parse_alter_database(&mut self) -> Result<AlterDatabase> {
        self.parser
            .expect_keyword(Keyword::DATABASE)
            .context(error::SyntaxSnafu)?;

        let database_name = self
            .parser
            .parse_object_name(false)
            .context(error::SyntaxSnafu)?;
        let database_name = Self::canonicalize_object_name(database_name)?;

        match self.parser.peek_token().token {
            Token::Word(w) => {
                if w.value.eq_ignore_ascii_case("UNSET") {
                    let _ = self.parser.next_token();
                    let keys = self
                        .parser
                        .parse_comma_separated(parse_string_option_names)
                        .context(error::SyntaxSnafu)?
                        .into_iter()
                        .collect();
                    Ok(AlterDatabase::new(
                        database_name,
                        AlterDatabaseOperation::UnsetDatabaseOption { keys },
                    ))
                } else if w.keyword == Keyword::SET {
                    let _ = self.parser.next_token();
                    let options = self
                        .parser
                        .parse_comma_separated(parse_string_options)
                        .context(error::SyntaxSnafu)?
                        .into_iter()
                        .map(|(key, value)| KeyValueOption { key, value })
                        .collect();
                    Ok(AlterDatabase::new(
                        database_name,
                        AlterDatabaseOperation::SetDatabaseOption { options },
                    ))
                } else {
                    self.expected(
                        "SET or UNSET after ALTER DATABASE",
                        self.parser.peek_token(),
                    )
                }
            }
            unexpected => self.unsupported(unexpected.to_string()),
        }
    }

    fn parse_alter_table(&mut self) -> Result<AlterTable> {
        self.parser
            .expect_keyword(Keyword::TABLE)
            .context(error::SyntaxSnafu)?;

        let raw_table_name = self
            .parser
            .parse_object_name(false)
            .context(error::SyntaxSnafu)?;
        let table_name = Self::canonicalize_object_name(raw_table_name)?;

        let alter_operation = match self.parser.peek_token().token {
            Token::Word(w) => {
                if w.value.eq_ignore_ascii_case("MODIFY") {
                    self.parse_alter_table_modify()?
                } else if w.value.eq_ignore_ascii_case("UNSET") {
                    self.parse_alter_table_unset()?
                } else if w.value.eq_ignore_ascii_case("REPARTITION") {
                    self.parse_alter_table_repartition()?
                } else if w.value.eq_ignore_ascii_case("SPLIT") {
                    self.parse_alter_table_split_partition()?
                } else if w.value.eq_ignore_ascii_case("MERGE") {
                    self.parse_alter_table_merge_partition()?
                } else {
                    match w.keyword {
                        Keyword::PARTITION => self.parse_alter_table_partition()?,
                        Keyword::ADD => self.parse_alter_table_add()?,
                        Keyword::DROP => {
                            let _ = self.parser.next_token();
                            self.parser
                                .expect_keyword(Keyword::COLUMN)
                                .context(error::SyntaxSnafu)?;
                            let name = Self::canonicalize_identifier(
                                self.parser.parse_identifier().context(error::SyntaxSnafu)?,
                            );
                            AlterTableOperation::DropColumn { name }
                        }
                        Keyword::RENAME => {
                            let _ = self.parser.next_token();
                            let new_table_name_obj_raw =
                                self.parse_object_name().context(error::SyntaxSnafu)?;
                            let new_table_name_obj =
                                Self::canonicalize_object_name(new_table_name_obj_raw)?;
                            let new_table_name = match &new_table_name_obj.0[..] {
                                [ObjectNamePart::Identifier(table)] => table.clone(),
                                _ => {
                                    return Err(ParserError::ParserError(format!(
                                        "expect table name, actual: {new_table_name_obj}"
                                    )))
                                    .context(error::SyntaxSnafu);
                                }
                            };
                            AlterTableOperation::RenameTable { new_table_name }
                        }
                        Keyword::SET => {
                            let _ = self.parser.next_token();
                            let options = self
                                .parser
                                .parse_comma_separated(parse_string_options)
                                .context(error::SyntaxSnafu)?
                                .into_iter()
                                .map(|(key, value)| KeyValueOption { key, value })
                                .collect();
                            AlterTableOperation::SetTableOptions { options }
                        }
                        _ => self.expected(
                            "ADD or DROP or MODIFY or RENAME or SET or UNSET or REPARTITION or SPLIT or MERGE or PARTITION after ALTER TABLE",
                            self.parser.peek_token(),
                        )?,
                    }
                }
            }
            unexpected => self.unsupported(unexpected.to_string())?,
        };

        let options = parse_with_options(&mut self.parser)?;
        // TODO(weny): Respect the DDL options (e.g., WAIT and TIMEOUT) after the ALTER TABLE statement.
        Ok(AlterTable::new(table_name, alter_operation, options))
    }

    fn parse_alter_table_unset(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();
        let keys = self
            .parser
            .parse_comma_separated(parse_string_option_names)
            .context(error::SyntaxSnafu)?
            .into_iter()
            .collect();

        Ok(AlterTableOperation::UnsetTableOptions { keys })
    }

    fn parse_alter_table_repartition(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();

        let from_exprs = self.parse_repartition_expr_list()?;
        let partition_columns = self.parse_optional_repartition_columns()?;

        self.parser
            .expect_keyword(Keyword::INTO)
            .context(error::SyntaxSnafu)?;
        let into_exprs = self.parse_repartition_expr_list()?;

        if matches!(self.parser.peek_token().token, Token::Comma) {
            return self.expected("end of REPARTITION clause", self.parser.peek_token());
        }

        Ok(AlterTableOperation::Repartition {
            operation: match partition_columns {
                Some(partition_columns) => RepartitionOperation::with_partition_columns(
                    from_exprs,
                    into_exprs,
                    partition_columns,
                ),
                None => RepartitionOperation::new(from_exprs, into_exprs),
            },
        })
    }

    fn parse_alter_table_partition(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();
        let partitions = self.parse_partition_on_columns()?;
        if partitions.exprs.is_empty() {
            return Err(ParserError::ParserError(
                "PARTITION ON COLUMNS requires at least one partition expression".to_string(),
            ))
            .context(error::SyntaxSnafu);
        }

        Ok(AlterTableOperation::Partition { partitions })
    }

    fn parse_alter_table_split_partition(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();
        self.parser
            .expect_keyword(Keyword::PARTITION)
            .context(error::SyntaxSnafu)?;

        let from_exprs = self.parse_repartition_expr_list()?;
        if from_exprs.len() != 1 {
            return self.expected(
                "single partition expression inside SPLIT PARTITION clause",
                self.parser.peek_token(),
            );
        }

        let partition_columns = self.parse_optional_repartition_columns()?;

        self.parser
            .expect_keyword(Keyword::INTO)
            .context(error::SyntaxSnafu)?;
        let into_exprs = self.parse_repartition_expr_list()?;

        if matches!(self.parser.peek_token().token, Token::Comma) {
            return self.expected("end of SPLIT PARTITION clause", self.parser.peek_token());
        }
        if matches!(&self.parser.peek_token().token, Token::Word(w) if w.keyword == Keyword::ON) {
            return self.expected("end of SPLIT PARTITION clause", self.parser.peek_token());
        }

        Ok(AlterTableOperation::Repartition {
            operation: match partition_columns {
                Some(partition_columns) => RepartitionOperation::with_partition_columns(
                    from_exprs,
                    into_exprs,
                    partition_columns,
                ),
                None => RepartitionOperation::new(from_exprs, into_exprs),
            },
        })
    }

    fn parse_optional_repartition_columns(&mut self) -> Result<Option<Vec<Ident>>> {
        if !self.parser.parse_keywords(&[Keyword::ON, Keyword::COLUMNS]) {
            return Ok(None);
        }

        let raw_column_list = self
            .parser
            .parse_parenthesized_column_list(Mandatory, false)
            .context(error::SyntaxSnafu)?;
        let column_list = raw_column_list
            .into_iter()
            .map(Self::canonicalize_identifier)
            .collect();

        Ok(Some(column_list))
    }

    fn parse_alter_table_merge_partition(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();
        self.parser
            .expect_keyword(Keyword::PARTITION)
            .context(error::SyntaxSnafu)?;

        let from_exprs = self.parse_repartition_expr_list()?;
        let mut expr_iter = from_exprs.iter().cloned();
        let Some(first) = expr_iter.next() else {
            return self.expected(
                "expression inside MERGE PARTITION clause",
                self.parser.peek_token(),
            );
        };
        let merged_expr = expr_iter.fold(first, |left, right| Expr::BinaryOp {
            left: Box::new(left),
            op: BinaryOperator::Or,
            right: Box::new(right),
        });

        if matches!(self.parser.peek_token().token, Token::Comma) {
            return self.expected("end of MERGE PARTITION clause", self.parser.peek_token());
        }

        Ok(AlterTableOperation::Repartition {
            operation: RepartitionOperation::new(from_exprs, vec![merged_expr]),
        })
    }

    fn parse_repartition_expr_list(&mut self) -> Result<Vec<Expr>> {
        self.parser
            .expect_token(&Token::LParen)
            .context(error::SyntaxSnafu)?;

        if matches!(self.parser.peek_token().token, Token::RParen) {
            return self.expected(
                "expression inside REPARTITION clause",
                self.parser.peek_token(),
            );
        }

        let mut exprs = Vec::new();
        loop {
            let expr = self.parser.parse_expr().context(error::SyntaxSnafu)?;
            exprs.push(expr);

            match self.parser.peek_token().token {
                Token::Comma => {
                    self.parser.next_token();
                    if matches!(self.parser.peek_token().token, Token::RParen) {
                        self.parser.next_token();
                        break;
                    }
                }
                Token::RParen => {
                    self.parser.next_token();
                    break;
                }
                _ => {
                    return self.expected(
                        "comma or right parenthesis after repartition expression",
                        self.parser.peek_token(),
                    );
                }
            }
        }

        Ok(exprs)
    }

    fn parse_alter_table_add(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();
        if let Some(constraint) = self
            .parser
            .parse_optional_table_constraint()
            .context(error::SyntaxSnafu)?
        {
            Ok(AlterTableOperation::AddConstraint(constraint))
        } else {
            self.parser.prev_token();
            let mut add_columns = vec![self.parse_add_column()?];
            while self.parser.consume_token(&Token::Comma) {
                if matches!(
                    self.parser.peek_token().token,
                    Token::SemiColon | Token::EOF
                ) || self.matches_keyword(Keyword::WITH)
                {
                    break;
                }
                add_columns.push(self.parse_add_column()?);
            }
            Ok(AlterTableOperation::AddColumns { add_columns })
        }
    }

    fn parse_add_column(&mut self) -> Result<AddColumn> {
        self.parser
            .expect_keyword(Keyword::ADD)
            .context(error::SyntaxSnafu)?;
        let _ = self.parser.parse_keyword(Keyword::COLUMN);
        let add_if_not_exists =
            self.parser
                .parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        let column = self.parse_column_def(true)?;

        #[cfg(feature = "enterprise")]
        ensure!(
            column.extensions.hll_precision.is_none()
                && column.extensions.kll_capacity.is_none()
                && column.extensions.mg_capacity.is_none(),
            InvalidColumnOptionSnafu {
                name: column.name().to_string(),
                msg: "ADD COLUMN does not support inline sketch indexes"
            }
        );
        // These attributes need ALTER-specific execution support.
        ensure!(
            column.extensions.fulltext_index_options.is_none()
                && column.extensions.skipping_index_options.is_none()
                && column.extensions.path_index_options.is_none()
                && column.extensions.inverted_index_options.is_none()
                && !column
                    .options()
                    .iter()
                    .any(|option| matches!(option.option, ColumnOption::DialectSpecific(_))),
            InvalidColumnOptionSnafu {
                name: column.name().to_string(),
                msg: "ADD COLUMN does not support inline indexes or TIME INDEX",
            }
        );

        let location = if self.parser.parse_keyword(Keyword::FIRST) {
            Some(AddColumnLocation::First)
        } else if matches!(self.parser.peek_token().token, Token::Word(word) if word.value.eq_ignore_ascii_case("AFTER"))
        {
            self.parser.next_token();
            let name = Self::canonicalize_identifier(
                self.parser.parse_identifier().context(error::SyntaxSnafu)?,
            );
            Some(AddColumnLocation::After {
                column_name: name.value,
            })
        } else {
            None
        };
        Ok(AddColumn {
            column,
            location,
            add_if_not_exists,
        })
    }

    fn parse_alter_table_drop_default(
        &mut self,
        column_name: Ident,
    ) -> Result<AlterTableOperation> {
        let drop_default = DropDefaultsOperation(column_name);
        if self.parser.consume_token(&Token::Comma) {
            let mut columns = self
                .parser
                .parse_comma_separated(parse_alter_column_drop_default)
                .context(error::SyntaxSnafu)?;
            columns.insert(0, drop_default);
            Ok(AlterTableOperation::DropDefaults { columns })
        } else {
            Ok(AlterTableOperation::DropDefaults {
                columns: vec![drop_default],
            })
        }
    }

    fn parse_alter_table_set_default(&mut self, column_name: Ident) -> Result<AlterTableOperation> {
        let default_constraint = self.parser.parse_expr().context(error::SyntaxSnafu)?;
        let set_default = SetDefaultsOperation {
            column_name,
            default_constraint,
        };
        if self.parser.consume_token(&Token::Comma) {
            let mut defaults = self
                .parser
                .parse_comma_separated(parse_alter_column_set_default)
                .context(error::SyntaxSnafu)?;
            defaults.insert(0, set_default);
            Ok(AlterTableOperation::SetDefaults { defaults })
        } else {
            Ok(AlterTableOperation::SetDefaults {
                defaults: vec![set_default],
            })
        }
    }

    fn parse_alter_table_modify(&mut self) -> Result<AlterTableOperation> {
        let _ = self.parser.next_token();
        self.parser
            .expect_keyword(Keyword::COLUMN)
            .context(error::SyntaxSnafu)?;
        let column_name = Self::canonicalize_identifier(
            self.parser.parse_identifier().context(error::SyntaxSnafu)?,
        );

        match self.parser.peek_token().token {
            Token::Word(w) => {
                if w.value.eq_ignore_ascii_case("UNSET") {
                    // consume the current token.
                    self.parser.next_token();
                    self.parse_alter_column_unset_index(column_name)
                } else if w.keyword == Keyword::SET {
                    // consume the current token.
                    self.parser.next_token();
                    if let Token::Word(w) = self.parser.peek_token().token
                        && matches!(w.keyword, Keyword::DEFAULT)
                    {
                        self.parser
                            .expect_keyword(Keyword::DEFAULT)
                            .context(error::SyntaxSnafu)?;
                        self.parse_alter_table_set_default(column_name)
                    } else {
                        self.parse_alter_column_set_index(column_name)
                    }
                } else if w.keyword == Keyword::DROP {
                    // consume the current token.
                    self.parser.next_token();
                    self.parser
                        .expect_keyword(Keyword::DEFAULT)
                        .context(error::SyntaxSnafu)?;
                    self.parse_alter_table_drop_default(column_name)
                } else {
                    if let Some((_, extensions)) = parse_json2_type_and_options(&mut self.parser)? {
                        ensure!(
                            extensions.path_index_options.is_none(),
                            InvalidColumnOptionSnafu {
                                name: column_name.to_string(),
                                msg: "MODIFY COLUMN does not support PATHS INDEX",
                            }
                        );
                        return Ok(AlterTableOperation::SetJsonSettings {
                            column_name,
                            json2_options: extensions.json2_options,
                        });
                    }

                    Ok(AlterTableOperation::ModifyColumnType {
                        column_name,
                        target_type: self.parser.parse_data_type().context(error::SyntaxSnafu)?,
                        json2_options: None,
                    })
                }
            }
            _ => self.expected(
                "SET or UNSET or data type after MODIFY COLUMN",
                self.parser.peek_token(),
            )?,
        }
    }

    fn parse_alter_column_unset_index(
        &mut self,
        column_name: Ident,
    ) -> Result<AlterTableOperation> {
        match self.parser.next_token() {
            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.keyword == Keyword::FULLTEXT => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::UnsetIndex {
                    options: UnsetIndexOperation::Fulltext { column_name },
                })
            }

            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case(INVERTED) => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::UnsetIndex {
                    options: UnsetIndexOperation::Inverted { column_name },
                })
            }

            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case("SKIPPING") => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::UnsetIndex {
                    options: UnsetIndexOperation::Skipping { column_name },
                })
            }
            #[cfg(feature = "enterprise")]
            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case("HLL") => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::UnsetIndex {
                    options: UnsetIndexOperation::Hll { column_name },
                })
            }
            #[cfg(feature = "enterprise")]
            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case("KLL") => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::UnsetIndex {
                    options: UnsetIndexOperation::Kll { column_name },
                })
            }
            #[cfg(feature = "enterprise")]
            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case("MG") => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::UnsetIndex {
                    options: UnsetIndexOperation::Mg { column_name },
                })
            }
            _ => self.expected(
                format!(
                    "{:?} OR INVERTED INDEX OR SKIPPING INDEX",
                    Keyword::FULLTEXT
                )
                .as_str(),
                self.parser.peek_token(),
            ),
        }
    }

    fn parse_alter_column_set_index(&mut self, column_name: Ident) -> Result<AlterTableOperation> {
        #[cfg(feature = "enterprise")]
        if let Token::Word(word) = self.parser.peek_token().token {
            match word.value.to_ascii_uppercase().as_str() {
                "HLL" => {
                    let precision = Self::parse_hll_index(&mut self.parser, &column_name, false)?;
                    return Ok(AlterTableOperation::SetIndex {
                        options: SetIndexOperation::Hll {
                            column_name,
                            precision,
                        },
                    });
                }
                "KLL" => {
                    let capacity = Self::parse_kll_index(&mut self.parser, &column_name, false)?;
                    return Ok(AlterTableOperation::SetIndex {
                        options: SetIndexOperation::Kll {
                            column_name,
                            capacity,
                        },
                    });
                }
                "MG" => {
                    let capacity = Self::parse_mg_index(&mut self.parser, &column_name, false)?;
                    return Ok(AlterTableOperation::SetIndex {
                        options: SetIndexOperation::Mg {
                            column_name,
                            capacity,
                        },
                    });
                }
                _ => {}
            }
        }
        match self.parser.next_token() {
            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.keyword == Keyword::FULLTEXT => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                self.parse_alter_column_fulltext(column_name)
            }

            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case(INVERTED) => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                Ok(AlterTableOperation::SetIndex {
                    options: SetIndexOperation::Inverted { column_name },
                })
            }

            TokenWithSpan {
                token: Token::Word(w),
                ..
            } if w.value.eq_ignore_ascii_case("SKIPPING") => {
                self.parser
                    .expect_keyword(Keyword::INDEX)
                    .context(error::SyntaxSnafu)?;
                self.parse_alter_column_skipping(column_name)
            }
            t => self.expected(
                format!("{:?} OR INVERTED OR SKIPPING INDEX", Keyword::FULLTEXT).as_str(),
                t,
            ),
        }
    }

    fn parse_alter_column_fulltext(&mut self, column_name: Ident) -> Result<AlterTableOperation> {
        let mut options = self
            .parser
            .parse_options(Keyword::WITH)
            .context(error::SyntaxSnafu)?
            .into_iter()
            .map(parse_option_string)
            .collect::<Result<HashMap<String, OptionValue>>>()?;

        for key in options.keys() {
            ensure!(
                validate_column_fulltext_create_option(key),
                InvalidColumnOptionSnafu {
                    name: column_name.to_string(),
                    msg: format!("invalid FULLTEXT option: {key}"),
                }
            );
        }

        options.insert(
            COLUMN_FULLTEXT_CHANGE_OPT_KEY_ENABLE.to_string(),
            "true".to_string().into(),
        );

        let options = OptionMap::new(options).into_map();
        Ok(AlterTableOperation::SetIndex {
            options: SetIndexOperation::Fulltext {
                column_name,
                options: options.try_into().context(SetFulltextOptionSnafu)?,
            },
        })
    }

    fn parse_alter_column_skipping(&mut self, column_name: Ident) -> Result<AlterTableOperation> {
        let options = self
            .parser
            .parse_options(Keyword::WITH)
            .context(error::SyntaxSnafu)?
            .into_iter()
            .map(parse_option_string)
            .collect::<Result<Vec<_>>>()?;

        for (key, _) in options.iter() {
            ensure!(
                validate_column_skipping_index_create_option(key),
                InvalidColumnOptionSnafu {
                    name: column_name.to_string(),
                    msg: format!("invalid SKIPPING INDEX option: {key}"),
                }
            );
        }

        let options = OptionMap::new(options).into_map();
        Ok(AlterTableOperation::SetIndex {
            options: SetIndexOperation::Skipping {
                column_name,
                options: options
                    .try_into()
                    .context(error::SetSkippingIndexOptionSnafu)?,
            },
        })
    }
}

fn parse_alter_column_drop_default(
    parser: &mut Parser,
) -> std::result::Result<DropDefaultsOperation, ParserError> {
    parser.expect_keywords(&[Keyword::MODIFY, Keyword::COLUMN])?;
    let column_name = ParserContext::canonicalize_identifier(parser.parse_identifier()?);
    let t = parser.next_token();
    match t.token {
        Token::Word(w) if w.keyword == Keyword::DROP => {
            parser.expect_keyword(Keyword::DEFAULT)?;
            Ok(DropDefaultsOperation(column_name))
        }
        _ => Err(ParserError::ParserError(format!(
            "Unexpected keyword, expect DROP, got: `{t}`"
        ))),
    }
}

fn parse_alter_column_set_default(
    parser: &mut Parser,
) -> std::result::Result<SetDefaultsOperation, ParserError> {
    parser.expect_keywords(&[Keyword::MODIFY, Keyword::COLUMN])?;
    let column_name = ParserContext::canonicalize_identifier(parser.parse_identifier()?);
    let t = parser.next_token();
    match t.token {
        Token::Word(w) if w.keyword == Keyword::SET => {
            parser.expect_keyword(Keyword::DEFAULT)?;
            if let Ok(default_constraint) = parser.parse_expr() {
                Ok(SetDefaultsOperation {
                    column_name,
                    default_constraint,
                })
            } else {
                Err(ParserError::ParserError(format!(
                    "Invalid default value after SET DEFAULT, got: `{}`",
                    parser.peek_token()
                )))
            }
        }
        _ => Err(ParserError::ParserError(format!(
            "Unexpected keyword, expect SET, got: `{t}`"
        ))),
    }
}

/// Parses a string literal and an optional string literal value.
fn parse_string_options(parser: &mut Parser) -> std::result::Result<(String, String), ParserError> {
    let name = parser.parse_literal_string()?;
    parser.expect_token(&Token::Eq)?;
    let value = if parser.parse_keyword(Keyword::NULL) {
        "".to_string()
    } else {
        let next_token = parser.peek_token();
        if let Token::Number(number_as_string, _) = next_token.token {
            parser.advance_token();
            number_as_string
        } else {
            parser.parse_literal_string().map_err(|_|{
                ParserError::ParserError(format!("Unexpected option value for alter table statements, expect string literal, numeric literal or NULL, got: `{}`", next_token))
            })?
        }
    };
    Ok((name, value))
}

/// Parses a comma separated list of string literals.
fn parse_string_option_names(parser: &mut Parser) -> std::result::Result<String, ParserError> {
    parser.parse_literal_string()
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use common_error::ext::ErrorExt;
    use datatypes::schema::{FulltextAnalyzer, FulltextBackend, FulltextOptions};
    use sqlparser::ast::{ColumnDef, ColumnOption, ColumnOptionDef, DataType};

    use super::*;
    use crate::ast::ObjectNamePartExt;
    use crate::dialect::GreptimeDbDialect;
    use crate::parser::ParseOptions;
    use crate::statements::alter::AlterDatabaseOperation;
    use crate::statements::create::{Column, ColumnExtensions};

    #[test]
    fn test_add_column_matches_create_table() {
        for (definition, location) in [
            (
                "payload JSON2(max_auto_expanded_paths = 100, service STRING) NOT NULL",
                "AFTER ts",
            ),
            ("payload JSON2(service STRING) NULL", "FIRST"),
            ("embedding VECTOR(3) NOT NULL", "AFTER ts"),
            ("reading INT DEFAULT 42 COMMENT 'value'", ""),
            ("\"select\" STRING NULL", ""),
        ] {
            let parse = |sql: &str| {
                ParserContext::create_with_dialect(
                    sql,
                    &GreptimeDbDialect {},
                    ParseOptions::default(),
                )
                .unwrap()
                .pop()
                .unwrap()
            };
            let Statement::CreateTable(create) = parse(&format!(
                "CREATE TABLE t ({definition}, n INT, ts TIMESTAMP TIME INDEX)"
            )) else {
                unreachable!()
            };
            let Statement::AlterTable(alter) = parse(&format!(
                "ALTER TABLE t ADD COLUMN {definition} {location}, ADD COLUMN n INT"
            )) else {
                unreachable!()
            };
            let AlterTableOperation::AddColumns { add_columns } = alter.alter_operation() else {
                unreachable!()
            };
            assert_eq!(add_columns.len(), 2);
            for (expected, actual) in create.columns.iter().zip(add_columns) {
                assert_eq!(expected, &actual.column);
            }
            let Statement::AlterTable(roundtrip) = parse(&alter.to_string()) else {
                unreachable!()
            };
            assert_eq!(alter, roundtrip);
        }
    }

    #[test]
    fn test_add_column_after_roundtrips_column_name() {
        for (after, expected, rendered) in [
            ("prev", "prev", r#"AFTER prev"#),
            ("null", "null", r#"AFTER null"#),
            ("select", "select", r#"AFTER select"#),
            ("interval", "interval", r#"AFTER interval"#),
            ("time", "time", r#"AFTER time"#),
            (r#""Prev.Col""#, "Prev.Col", r#"AFTER "Prev.Col""#),
            (r#""A""B""#, "A\"B", r#"AFTER "A""B""#),
            (r#""A""""B""#, "A\"\"B", r#"AFTER "A""""B""#),
            (r#""A""""""B""#, "A\"\"\"B", r#"AFTER "A""""""B""#),
        ] {
            let parse = |sql: &str| {
                ParserContext::create_with_dialect(
                    sql,
                    &GreptimeDbDialect {},
                    ParseOptions::default(),
                )
                .unwrap()
                .pop()
                .unwrap()
            };
            let Statement::AlterTable(alter) =
                parse(&format!("ALTER TABLE t ADD COLUMN c INT AFTER {after}"))
            else {
                unreachable!()
            };
            assert!(
                alter.to_string().ends_with(rendered),
                "expected suffix {rendered}, got: {alter}"
            );

            let Statement::AlterTable(reparsed) = parse(&alter.to_string()) else {
                unreachable!()
            };
            let AlterTableOperation::AddColumns { add_columns } = reparsed.alter_operation() else {
                unreachable!()
            };
            let Some(AddColumnLocation::After { column_name }) = &add_columns[0].location else {
                panic!("expected AFTER location, got: {reparsed}");
            };
            assert_eq!(expected, column_name.as_str());
        }
    }

    #[test]
    fn test_rename_table_roundtrips_table_name() {
        let roundtrip = |sql: &str, dialect: &dyn sqlparser::dialect::Dialect| {
            let stmt = ParserContext::create_with_dialect(sql, dialect, ParseOptions::default())
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(sql, stmt.to_string());
        };
        for sql in [
            "ALTER TABLE t RENAME t_new",
            r#"ALTER TABLE t RENAME "T_New""#,
            r#"ALTER TABLE t RENAME "t.new""#,
        ] {
            roundtrip(sql, &GreptimeDbDialect {});
        }
        for sql in [
            "ALTER TABLE t RENAME `T_New`",
            "ALTER TABLE t RENAME `t.new`",
        ] {
            roundtrip(sql, &sqlparser::dialect::MySqlDialect {});
        }
    }

    #[test]
    fn test_add_column_rejects_unsupported_attributes() {
        for definition in [
            "payload STRING FULLTEXT INDEX",
            "payload STRING SKIPPING INDEX",
            "payload STRING INVERTED INDEX",
            "payload JSON2(PATHS INDEX)",
            "payload JSON2(path STRING, PATHS INDEX WITH (granularity = '2'))",
            "ts TIMESTAMP TIME INDEX",
        ] {
            let err = ParserContext::create_with_dialect(
                &format!("ALTER TABLE t ADD COLUMN {definition}"),
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap_err();
            assert!(
                err.to_string()
                    .contains("ADD COLUMN does not support inline indexes or TIME INDEX"),
                "{err}"
            );
        }
    }

    #[test]
    fn test_parse_alter_database() {
        let sql = "ALTER DATABASE test_db SET 'a'='A', 'b' = 'B'";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterDatabase { .. });
        match statement {
            Statement::AlterDatabase(alter_database) => {
                assert_eq!("test_db", alter_database.database_name().0[0].to_string());

                let alter_operation = alter_database.alter_operation();
                assert_matches!(
                    alter_operation,
                    AlterDatabaseOperation::SetDatabaseOption { .. }
                );
                match alter_operation {
                    AlterDatabaseOperation::SetDatabaseOption { options } => {
                        assert_eq!(2, options.len());
                        assert_eq!("a", options[0].key);
                        assert_eq!("A", options[0].value);
                        assert_eq!("b", options[1].key);
                        assert_eq!("B", options[1].value);
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
        let sql = "ALTER DATABASE test_db UNSET 'a', 'b'";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());
        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterDatabase { .. });
        match statement {
            Statement::AlterDatabase(alter_database) => {
                assert_eq!("test_db", alter_database.database_name().0[0].to_string());
                let alter_operation = alter_database.alter_operation();
                assert_matches!(
                    alter_operation,
                    AlterDatabaseOperation::UnsetDatabaseOption { .. }
                );
                match alter_operation {
                    AlterDatabaseOperation::UnsetDatabaseOption { keys } => {
                        assert_eq!(2, keys.len());
                        assert_eq!("a", keys[0]);
                        assert_eq!("b", keys[1]);
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_alter_add_column() {
        let sql = "ALTER TABLE my_metric_1 ADD tagk_i STRING Null;";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(alter_operation, AlterTableOperation::AddColumns { .. });
                match alter_operation {
                    AlterTableOperation::AddColumns { add_columns } => {
                        assert_eq!(add_columns.len(), 1);
                        assert_eq!("tagk_i", add_columns[0].column.column_def.name.value);
                        assert_eq!(
                            DataType::String(None),
                            add_columns[0].column.column_def.data_type
                        );
                        assert!(
                            add_columns[0]
                                .column
                                .column_def
                                .options
                                .iter()
                                .any(|o| matches!(o.option, ColumnOption::Null))
                        );
                        assert_eq!(&None, &add_columns[0].location);
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_alter_add_column_with_first() {
        let sql = "ALTER TABLE my_metric_1 ADD tagk_i STRING Null FIRST;";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(alter_operation, AlterTableOperation::AddColumns { .. });
                match alter_operation {
                    AlterTableOperation::AddColumns { add_columns } => {
                        assert_eq!("tagk_i", add_columns[0].column.column_def.name.value);
                        assert_eq!(
                            DataType::String(None),
                            add_columns[0].column.column_def.data_type
                        );
                        assert!(
                            add_columns[0]
                                .column
                                .column_def
                                .options
                                .iter()
                                .any(|o| matches!(o.option, ColumnOption::Null))
                        );
                        assert_eq!(&Some(AddColumnLocation::First), &add_columns[0].location);
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_alter_add_column_with_after() {
        let sql =
            "ALTER TABLE my_metric_1 ADD tagk_i STRING Null AFTER ts, add column tagl_i String;";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(alter_operation, AlterTableOperation::AddColumns { .. });
                match alter_operation {
                    AlterTableOperation::AddColumns { add_columns } => {
                        let expecteds: Vec<(Option<AddColumnLocation>, ColumnDef)> = vec![
                            (
                                Some(AddColumnLocation::After {
                                    column_name: "ts".to_string(),
                                }),
                                ColumnDef {
                                    name: Ident::new("tagk_i"),
                                    data_type: DataType::String(None),
                                    options: vec![ColumnOptionDef {
                                        name: None,
                                        option: ColumnOption::Null,
                                    }],
                                },
                            ),
                            (
                                None,
                                ColumnDef {
                                    name: Ident::new("tagl_i"),
                                    data_type: DataType::String(None),
                                    options: vec![],
                                },
                            ),
                        ];
                        for (add_column, expected) in add_columns
                            .iter()
                            .zip(expecteds)
                            .collect::<Vec<(&AddColumn, (Option<AddColumnLocation>, ColumnDef))>>()
                        {
                            assert_eq!(add_column.column.column_def, expected.1);
                            assert_eq!(&expected.0, &add_column.location);
                        }
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_add_column_if_not_exists() {
        let sql = "ALTER TABLE test ADD COLUMN IF NOT EXISTS a INTEGER, ADD COLUMN b STRING, ADD COLUMN IF NOT EXISTS c INT;";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(result.len(), 1);
        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter) => {
                assert_eq!(alter.table_name.0[0].to_string(), "test");
                assert_matches!(
                    alter.alter_operation,
                    AlterTableOperation::AddColumns { .. }
                );
                match alter.alter_operation {
                    AlterTableOperation::AddColumns { add_columns } => {
                        let expected = [
                            AddColumn {
                                column: Column {
                                    column_def: ColumnDef {
                                        name: Ident::new("a"),
                                        data_type: DataType::Integer(None),
                                        options: vec![],
                                    },
                                    extensions: ColumnExtensions::default(),
                                },
                                location: None,
                                add_if_not_exists: true,
                            },
                            AddColumn {
                                column: Column {
                                    column_def: ColumnDef {
                                        name: Ident::new("b"),
                                        data_type: DataType::String(None),
                                        options: vec![],
                                    },
                                    extensions: ColumnExtensions::default(),
                                },
                                location: None,
                                add_if_not_exists: false,
                            },
                            AddColumn {
                                column: Column {
                                    column_def: ColumnDef {
                                        name: Ident::new("c"),
                                        data_type: DataType::Int(None),
                                        options: vec![],
                                    },
                                    extensions: ColumnExtensions::default(),
                                },
                                location: None,
                                add_if_not_exists: true,
                            },
                        ];
                        for (idx, add_column) in add_columns.into_iter().enumerate() {
                            assert_eq!(add_column, expected[idx]);
                        }
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_alter_table_repartition() {
        let sql = r#"
ALTER TABLE t REPARTITION (
  device_id < 100
) INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South',
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(operation.from_exprs.len(), 1);
                assert_eq!(operation.from_exprs[0].to_string(), "device_id < 100");
                assert_eq!(operation.into_exprs.len(), 2);
                assert!(operation.partition_columns.is_none());
                assert_eq!(
                    operation.into_exprs[0].to_string(),
                    "device_id < 100 AND area < 'South'"
                );
                assert_eq!(
                    operation.into_exprs[1].to_string(),
                    "device_id < 100 AND area >= 'South'"
                );
            }
        }
    }

    #[test]
    fn test_parse_alter_table_repartition_on_columns() {
        let sql = r#"
ALTER TABLE t REPARTITION (
  device_id < 100
)
ON COLUMNS (device_id, area)
INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(operation.from_exprs.len(), 1);
                assert_eq!(operation.from_exprs[0].to_string(), "device_id < 100");
                assert_eq!(operation.into_exprs.len(), 2);
                assert_eq!(
                    operation
                        .partition_columns
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|ident| ident.value.as_str())
                        .collect::<Vec<_>>(),
                    vec!["device_id", "area"]
                );
                assert_eq!(
                    operation.to_string(),
                    "(device_id < 100) ON COLUMNS (device_id, area) INTO (device_id < 100 AND area < 'South', device_id < 100 AND area >= 'South')"
                );
            }
        }
    }

    #[test]
    fn test_parse_alter_table_repartition_on_columns_with_options() {
        let sql = r#"
ALTER TABLE t REPARTITION (
  device_id < 100
)
ON COLUMNS (device_id, area)
INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
)
WITH (
  TIMEOUT = '5m',
  WAIT = false
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(
                    operation
                        .partition_columns
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|ident| ident.value.as_str())
                        .collect::<Vec<_>>(),
                    vec!["device_id", "area"]
                );
            }

            let options = alter_table.options().to_str_map();
            assert_eq!(options.get("timeout").unwrap(), &"5m");
            assert_eq!(options.get("wait").unwrap(), &"false");
            assert_eq!(options.len(), 2);
        }
    }

    #[test]
    fn test_parse_alter_table_partition_on_columns() {
        let sql = r#"
ALTER TABLE sensor_readings PARTITION ON COLUMNS (device_id, area) (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South',
  device_id >= 100 AND area <= 'East',
  device_id >= 100 AND area > 'East'
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Partition { .. }
            );

            if let AlterTableOperation::Partition { partitions } = alter_table.alter_operation() {
                assert_eq!(partitions.column_list.len(), 2);
                assert_eq!(partitions.column_list[0].value, "device_id");
                assert_eq!(partitions.column_list[1].value, "area");
                assert_eq!(partitions.exprs.len(), 4);
                assert_eq!(
                    partitions.exprs[0].to_string(),
                    "device_id < 100 AND area < 'South'"
                );
                assert_eq!(
                    partitions.exprs[3].to_string(),
                    "device_id >= 100 AND area > 'East'"
                );
            }
        }
    }

    #[test]
    fn test_parse_alter_table_partition_on_columns_with_options() {
        let sql = r#"
ALTER TABLE sensor_readings PARTITION ON COLUMNS (device_id) (
  device_id < 100,
  device_id >= 100
) WITH (
  TIMEOUT = '5m',
  WAIT = false
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Partition { .. }
            );
            let options = alter_table.options().to_str_map();
            assert_eq!(options.get("timeout").unwrap(), &"5m");
            assert_eq!(options.get("wait").unwrap(), &"false");
            assert_eq!(options.len(), 2);
        }
    }

    #[test]
    fn test_parse_alter_table_partition_on_columns_empty_columns() {
        let sql = r#"
ALTER TABLE sensor_readings PARTITION ON COLUMNS () (
  device_id < 100
);"#;
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());

        assert!(result.is_err());
    }

    #[test]
    fn test_parse_alter_table_partition_on_columns_empty_exprs() {
        let sql = r#"
ALTER TABLE sensor_readings PARTITION ON COLUMNS (device_id) ();"#;
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();

        assert_eq!(
            result.output_msg(),
            "Invalid SQL syntax: sql parser error: PARTITION ON COLUMNS requires at least one partition expression"
        );
    }

    #[test]
    fn test_parse_alter_table_split_partition() {
        let sql = r#"
ALTER TABLE metrics SPLIT PARTITION (
  device_id < 100
) INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(operation.from_exprs.len(), 1);
                assert_eq!(operation.from_exprs[0].to_string(), "device_id < 100");
                assert_eq!(operation.into_exprs.len(), 2);
                assert!(operation.partition_columns.is_none());
                assert_eq!(
                    operation.into_exprs[0].to_string(),
                    "device_id < 100 AND area < 'South'"
                );
                assert_eq!(
                    operation.into_exprs[1].to_string(),
                    "device_id < 100 AND area >= 'South'"
                );
            }
        }
    }

    #[test]
    fn test_parse_alter_table_split_partition_on_columns() {
        let sql = r#"
ALTER TABLE metrics SPLIT PARTITION (
  device_id < 100
)
ON COLUMNS (device_id, area)
INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(operation.from_exprs.len(), 1);
                assert_eq!(operation.from_exprs[0].to_string(), "device_id < 100");
                assert_eq!(operation.into_exprs.len(), 2);
                assert_eq!(
                    operation
                        .partition_columns
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|ident| ident.value.as_str())
                        .collect::<Vec<_>>(),
                    vec!["device_id", "area"]
                );
                assert_eq!(
                    operation.to_string(),
                    "(device_id < 100) ON COLUMNS (device_id, area) INTO (device_id < 100 AND area < 'South', device_id < 100 AND area >= 'South')"
                );
            }
        }
    }

    #[test]
    fn test_parse_alter_table_split_partition_on_columns_empty_columns() {
        let sql = r#"
ALTER TABLE metrics SPLIT PARTITION (
  device_id < 100
)
ON COLUMNS ()
INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
);"#;
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());

        assert!(result.is_err());
    }

    #[test]
    fn test_parse_alter_table_split_partition_on_columns_wrong_order() {
        let sql = r#"
ALTER TABLE metrics SPLIT PARTITION (
  device_id < 100
)
INTO (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
)
ON COLUMNS (device_id, area);"#;
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();

        assert_eq!(
            result.output_msg(),
            "Invalid SQL syntax: sql parser error: Expected end of SPLIT PARTITION clause, found: ON"
        );
    }

    #[test]
    fn test_parse_alter_table_merge_partition() {
        let sql = r#"
ALTER TABLE metrics MERGE PARTITION (
  device_id < 100,
  device_id >= 100
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(operation.from_exprs.len(), 2);
                assert_eq!(operation.from_exprs[0].to_string(), "device_id < 100");
                assert_eq!(operation.from_exprs[1].to_string(), "device_id >= 100");
                assert_eq!(operation.into_exprs.len(), 1);
                assert_eq!(
                    operation.into_exprs[0].to_string(),
                    "device_id < 100 OR device_id >= 100"
                );
            }
        }
    }

    #[test]
    fn test_parse_alter_table_merge_partition_on_columns_rejected() {
        let sql = r#"
ALTER TABLE metrics MERGE PARTITION (
  device_id < 100,
  device_id >= 100
)
ON COLUMNS (device_id, area)
INTO (
  device_id >= 0
);"#;
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();

        assert_eq!(
            result.output_msg(),
            "SQL statement is not supported, keyword: ON"
        );
    }

    #[test]
    fn test_parse_alter_table_merge_partition_with_options() {
        let sql = r#"
ALTER TABLE alter_repartition_table MERGE PARTITION (
  device_id < 100 AND area < 'South',
  device_id < 100 AND area >= 'South'
) WITH (
  TIMEOUT = '5m',
  WAIT = false
);"#;
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        if let Statement::AlterTable(alter_table) = statement {
            assert_matches!(
                alter_table.alter_operation(),
                AlterTableOperation::Repartition { .. }
            );

            if let AlterTableOperation::Repartition { operation } = alter_table.alter_operation() {
                assert_eq!(operation.from_exprs.len(), 2);
                assert_eq!(
                    operation.from_exprs[0].to_string(),
                    "device_id < 100 AND area < 'South'"
                );
                assert_eq!(
                    operation.from_exprs[1].to_string(),
                    "device_id < 100 AND area >= 'South'"
                );
                assert_eq!(operation.into_exprs.len(), 1);
            }

            // Verify WITH options are parsed
            let options = alter_table.options().to_str_map();
            assert_eq!(options.get("timeout").unwrap(), &"5m");
            assert_eq!(options.get("wait").unwrap(), &"false");
            assert_eq!(options.len(), 2);
        }
    }

    #[test]
    fn test_parse_alter_table_repartition_multiple() {
        let sql = r#"
ALTER TABLE metrics REPARTITION
(
  a < 10,
  a >= 10
) INTO (
  a < 20
),
(
  b < 20
) INTO (
  b < 10,
  b >= 10,
);"#;

        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();
        assert_eq!(
            result.output_msg(),
            "Invalid SQL syntax: sql parser error: Expected end of REPARTITION clause, found: ,"
        );
    }

    #[test]
    fn test_parse_alter_drop_column() {
        let sql = "ALTER TABLE my_metric_1 DROP a";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();
        let err = result.output_msg();
        assert_eq!(
            err,
            "Invalid SQL syntax: sql parser error: Expected: COLUMN, found: a at Line: 1, Column: 30"
        );

        let sql = "ALTER TABLE my_metric_1 DROP COLUMN a";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(alter_operation, AlterTableOperation::DropColumn { .. });
                match alter_operation {
                    AlterTableOperation::DropColumn { name } => {
                        assert_eq!("a", name.value);
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_alter_modify_column_type() {
        let sql_1 = "ALTER TABLE my_metric_1 MODIFY COLUMN a STRING";
        let result_1 = ParserContext::create_with_dialect(
            sql_1,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();

        let sql_2 = "ALTER TABLE my_metric_1 MODIFY COLUMN a STRING";
        let mut result_2 = ParserContext::create_with_dialect(
            sql_2,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();
        assert_eq!(result_1, result_2);
        assert_eq!(1, result_2.len());

        let statement = result_2.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(
                    alter_operation,
                    AlterTableOperation::ModifyColumnType { .. }
                );
                match alter_operation {
                    AlterTableOperation::ModifyColumnType {
                        column_name,
                        target_type,
                        json2_options,
                    } => {
                        assert_eq!("a", column_name.value);
                        assert_eq!(DataType::String(None), *target_type);
                        assert!(json2_options.is_none());
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_alter_rejects_path_index_operations() {
        for operation in [
            "ADD COLUMN payload JSON2(PATHS INDEX)",
            "MODIFY COLUMN payload JSON2(PATHS INDEX)",
            "MODIFY COLUMN payload JSON2(x STRING, PATHS INDEX)",
            "MODIFY COLUMN payload SET PATHS INDEX",
            "MODIFY COLUMN payload UNSET PATHS INDEX",
        ] {
            let sql = format!("ALTER TABLE t {operation}");
            assert!(
                ParserContext::create_with_dialect(
                    &sql,
                    &GreptimeDbDialect {},
                    ParseOptions::default(),
                )
                .is_err(),
                "accepted: {sql}"
            );
        }
    }

    #[test]
    fn test_parse_alter_json2() {
        let sql = r#"ALTER TABLE application_logs
MODIFY COLUMN attrs JSON2 (
    max_auto_expanded_paths = 2000,
    trace_id STRING,
    user.id STRING,
    user.name STRING,
    request_id STRING INVERTED INDEX
)"#;
        let mut statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        let Statement::AlterTable(alter_table) = statements.remove(0) else {
            unreachable!()
        };
        let AlterTableOperation::SetJsonSettings {
            column_name,
            json2_options: Some(options),
        } = alter_table.alter_operation()
        else {
            unreachable!()
        };

        assert_eq!("attrs", column_name.value);
        assert_eq!(Some(2000), options.max_auto_expanded_paths);
        assert_eq!(4, options.type_hints.len());
        assert_eq!(vec!["user", "id"], options.type_hints[1].path);
        assert!(options.type_hints[3].inverted_index);

        let formatted = alter_table.to_string();
        let reparsed = ParserContext::create_with_dialect(
            &formatted,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();
        assert_eq!(Statement::AlterTable(alter_table), reparsed[0]);

        let mut empty = ParserContext::create_with_dialect(
            "ALTER TABLE application_logs MODIFY COLUMN attrs JSON2 ()",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();
        let Statement::AlterTable(empty) = empty.remove(0) else {
            unreachable!()
        };
        let AlterTableOperation::SetJsonSettings { json2_options, .. } = empty.alter_operation()
        else {
            unreachable!()
        };
        assert!(json2_options.is_none());
    }

    #[test]
    fn test_parse_alter_change_column_alias_type() {
        let sql_1 = "ALTER TABLE my_metric_1 MODIFY COLUMN a MediumText";
        let mut result_1 = ParserContext::create_with_dialect(
            sql_1,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();

        match result_1.remove(0) {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(
                    alter_operation,
                    AlterTableOperation::ModifyColumnType { .. }
                );
                match alter_operation {
                    AlterTableOperation::ModifyColumnType {
                        column_name,
                        target_type,
                        json2_options,
                    } => {
                        assert_eq!("a", column_name.value);
                        assert_eq!(DataType::MediumText, *target_type);
                        assert!(json2_options.is_none());
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }

        let sql_2 = "ALTER TABLE my_metric_1 MODIFY COLUMN a TIMESTAMP_US";
        let mut result_2 = ParserContext::create_with_dialect(
            sql_2,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();

        match result_2.remove(0) {
            Statement::AlterTable(alter_table) => {
                assert_eq!("my_metric_1", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(
                    alter_operation,
                    AlterTableOperation::ModifyColumnType { .. }
                );
                match alter_operation {
                    AlterTableOperation::ModifyColumnType {
                        column_name,
                        target_type,
                        json2_options,
                    } => {
                        assert_eq!("a", column_name.value);
                        assert!(matches!(target_type, DataType::Timestamp(Some(6), _)));
                        assert!(json2_options.is_none());
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_parse_alter_rename_table() {
        let sql = "ALTER TABLE test_table table_t";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();
        let err = result.output_msg();
        assert_eq!(
            err,
            "Invalid SQL syntax: sql parser error: Expected ADD or DROP or MODIFY or RENAME or SET or UNSET or REPARTITION or SPLIT or MERGE or PARTITION after ALTER TABLE, found: table_t"
        );

        let sql = "ALTER TABLE test_table RENAME table_t";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());

        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("test_table", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_matches!(alter_operation, AlterTableOperation::RenameTable { .. });
                match alter_operation {
                    AlterTableOperation::RenameTable { new_table_name } => {
                        assert_eq!("table_t", new_table_name.value);
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn alter_sketch_index_feature_boundary() {
        for (index, parameter) in [
            ("HLL", "precision=12"),
            ("KLL", "capacity=128"),
            ("MG", "capacity=32"),
        ] {
            for clause in [
                format!("SET {index} INDEX WITH({parameter})"),
                format!("UNSET {index} INDEX"),
            ] {
                let sql = format!("ALTER TABLE metric MODIFY COLUMN __table_id {clause}");
                let result = ParserContext::create_with_dialect(
                    &sql,
                    &GreptimeDbDialect {},
                    ParseOptions::default(),
                );
                if cfg!(feature = "enterprise") {
                    assert_eq!(result.unwrap()[0].to_string(), sql);
                } else {
                    assert!(result.is_err(), "{sql}");
                }
            }
        }
    }

    fn check_parse_alter_table_set_options(sql: &str, expected: &[(&str, &str)]) {
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());
        let Statement::AlterTable(alter) = &result[0] else {
            unreachable!()
        };
        assert_eq!("test_table", alter.table_name.0[0].to_string());
        let AlterTableOperation::SetTableOptions { options } = &alter.alter_operation else {
            unreachable!()
        };

        assert_eq!(sql, alter.to_string());
        let res = options
            .iter()
            .map(|o| (o.key.as_str(), o.value.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(expected, &res);
    }

    fn check_parse_alter_table_unset_options(sql: &str, expected: &[&str]) {
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());
        let Statement::AlterTable(alter) = &result[0] else {
            unreachable!()
        };
        assert_eq!("test_table", alter.table_name.0[0].to_string());
        let AlterTableOperation::UnsetTableOptions { keys } = &alter.alter_operation else {
            unreachable!()
        };

        assert_eq!(sql, alter.to_string());
        assert_eq!(expected, keys);
    }

    #[test]
    fn test_parse_alter_table_set_options() {
        check_parse_alter_table_set_options("ALTER TABLE test_table SET 'a'='A'", &[("a", "A")]);
        check_parse_alter_table_set_options(
            "ALTER TABLE test_table SET 'a'='A','b'='B'",
            &[("a", "A"), ("b", "B")],
        );
        check_parse_alter_table_set_options(
            "ALTER TABLE test_table SET 'a'='A','b'='B','c'='C'",
            &[("a", "A"), ("b", "B"), ("c", "C")],
        );
        check_parse_alter_table_set_options("ALTER TABLE test_table SET 'a'=NULL", &[("a", "")]);

        ParserContext::create_with_dialect(
            "ALTER TABLE test_table SET a INTEGER",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap_err();
    }

    #[test]
    fn test_parse_alter_table_unset_options() {
        check_parse_alter_table_unset_options("ALTER TABLE test_table UNSET 'a'", &["a"]);
        check_parse_alter_table_unset_options("ALTER TABLE test_table UNSET 'a','b'", &["a", "b"]);
        ParserContext::create_with_dialect(
            "ALTER TABLE test_table UNSET a INTEGER",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap_err();
    }

    #[test]
    fn test_parse_alter_column_fulltext() {
        let sql = "ALTER TABLE test_table MODIFY COLUMN a SET FULLTEXT INDEX WITH(analyzer='English',case_sensitive='false',backend='bloom',granularity=1000,false_positive_rate=0.01)";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(1, result.len());
        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("test_table", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                match alter_operation {
                    AlterTableOperation::SetIndex {
                        options:
                            SetIndexOperation::Fulltext {
                                column_name,
                                options,
                            },
                    } => {
                        assert_eq!("a", column_name.value);
                        assert_eq!(
                            FulltextOptions::new_unchecked(
                                true,
                                FulltextAnalyzer::English,
                                false,
                                FulltextBackend::Bloom,
                                1000,
                                0.01,
                            ),
                            *options
                        );
                    }
                    _ => unreachable!(),
                };
            }
            _ => unreachable!(),
        }

        let quoted = r#"ALTER TABLE test_table MODIFY COLUMN a UNSET "FULLTEXT" INDEX"#;
        assert!(
            ParserContext::create_with_dialect(
                quoted,
                &GreptimeDbDialect {},
                ParseOptions::default()
            )
            .is_err()
        );

        let sql = "ALTER TABLE test_table MODIFY COLUMN a UNSET FULLTEXT INDEX";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());
        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("test_table", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_eq!(
                    alter_operation,
                    &AlterTableOperation::UnsetIndex {
                        options: UnsetIndexOperation::Fulltext {
                            column_name: Ident::new("a"),
                        }
                    }
                );
            }
            _ => unreachable!(),
        }

        let invalid_sql =
            "ALTER TABLE test_table MODIFY COLUMN a SET FULLTEXT INDEX WITH('abcd'='true')";
        let result = ParserContext::create_with_dialect(
            invalid_sql,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap_err();
        let err = result.to_string();
        assert_eq!(
            err,
            "Invalid column option, column name: a, error: invalid FULLTEXT option: abcd"
        );
    }

    #[test]
    fn test_parse_alter_column_inverted() {
        let sql = "ALTER TABLE test_table MODIFY COLUMN a SET INVERTED INDEX";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(1, result.len());
        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("test_table", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                match alter_operation {
                    AlterTableOperation::SetIndex {
                        options: SetIndexOperation::Inverted { column_name },
                    } => assert_eq!("a", column_name.value),
                    _ => unreachable!(),
                };
            }
            _ => unreachable!(),
        }

        let sql = "ALTER TABLE test_table MODIFY COLUMN a UNSET INVERTED INDEX";
        let mut result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(1, result.len());
        let statement = result.remove(0);
        assert_matches!(statement, Statement::AlterTable { .. });
        match statement {
            Statement::AlterTable(alter_table) => {
                assert_eq!("test_table", alter_table.table_name().0[0].to_string());

                let alter_operation = alter_table.alter_operation();
                assert_eq!(
                    alter_operation,
                    &AlterTableOperation::UnsetIndex {
                        options: UnsetIndexOperation::Inverted {
                            column_name: Ident::new("a"),
                        }
                    }
                );
            }
            _ => unreachable!(),
        }

        let invalid_sql = "ALTER TABLE test_table MODIFY COLUMN a SET INVERTED";
        ParserContext::create_with_dialect(
            invalid_sql,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap_err();
    }

    #[test]
    fn test_parse_alter_with_numeric_value() {
        for sql in [
            "ALTER TABLE test SET 'compaction.twcs.trigger_file_num'=8;",
            "ALTER TABLE test SET 'compaction.twcs.trigger_file_num'='8';",
        ] {
            let mut result = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            assert_eq!(1, result.len());

            let statement = result.remove(0);
            assert_matches!(statement, Statement::AlterTable { .. });
            match statement {
                Statement::AlterTable(alter_table) => {
                    let alter_operation = alter_table.alter_operation();
                    assert_matches!(alter_operation, AlterTableOperation::SetTableOptions { .. });
                    match alter_operation {
                        AlterTableOperation::SetTableOptions { options } => {
                            assert_eq!(options.len(), 1);
                            assert_eq!(options[0].key, "compaction.twcs.trigger_file_num");
                            assert_eq!(options[0].value, "8");
                        }
                        _ => unreachable!(),
                    }
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn test_parse_alter_drop_default() {
        let columns = vec![vec!["a"], vec!["a", "b", "c"]];
        for col in columns {
            let sql = col
                .iter()
                .map(|x| format!("MODIFY COLUMN {x} DROP DEFAULT"))
                .collect::<Vec<String>>()
                .join(",");
            let sql = format!("ALTER TABLE test_table {sql}");
            let mut result = ParserContext::create_with_dialect(
                &sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            assert_eq!(1, result.len());
            let statement = result.remove(0);
            assert_matches!(statement, Statement::AlterTable { .. });
            match statement {
                Statement::AlterTable(alter_table) => {
                    assert_eq!(
                        "test_table",
                        alter_table.table_name().0[0].to_string_unquoted()
                    );
                    let alter_operation = alter_table.alter_operation();
                    match alter_operation {
                        AlterTableOperation::DropDefaults { columns } => {
                            assert_eq!(col.len(), columns.len());
                            for i in 0..columns.len() {
                                assert_eq!(col[i], columns[i].0.value);
                            }
                        }
                        _ => unreachable!(),
                    }
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn test_parse_alter_set_default() {
        let columns = vec![vec!["a"], vec!["a", "b"], vec!["a", "b", "c"]];
        for col in columns {
            let sql = col
                .iter()
                .map(|x| format!("MODIFY COLUMN {x} SET DEFAULT 100"))
                .collect::<Vec<String>>()
                .join(",");
            let sql = format!("ALTER TABLE test_table {sql}");
            let mut result = ParserContext::create_with_dialect(
                &sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            assert_eq!(1, result.len());
            let statement = result.remove(0);
            assert_matches!(statement, Statement::AlterTable { .. });
            match statement {
                Statement::AlterTable(alter_table) => {
                    assert_eq!("test_table", alter_table.table_name().to_string());
                    let alter_operation = alter_table.alter_operation();
                    match alter_operation {
                        AlterTableOperation::SetDefaults { defaults } => {
                            assert_eq!(col.len(), defaults.len());
                            for i in 0..defaults.len() {
                                assert_eq!(col[i], defaults[i].column_name.to_string());
                                assert_eq!(
                                    "100".to_string(),
                                    defaults[i].default_constraint.to_string()
                                );
                            }
                        }
                        _ => unreachable!(),
                    }
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn test_parse_alter_set_default_invalid() {
        let sql = "ALTER TABLE test_table MODIFY COLUMN a SET 100;";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();
        let err = result.output_msg();
        assert_eq!(
            err,
            "Invalid SQL syntax: sql parser error: Expected FULLTEXT OR INVERTED OR SKIPPING INDEX, found: 100"
        );

        let sql = "ALTER TABLE test_table MODIFY COLUMN a SET DEFAULT 100, b SET DEFAULT 200";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();
        let err = result.output_msg();
        assert_eq!(
            err,
            "Invalid SQL syntax: sql parser error: Expected: MODIFY, found: b at Line: 1, Column: 57"
        );

        let sql = "ALTER TABLE test_table MODIFY COLUMN a SET DEFAULT 100, MODIFY COLUMN b DROP DEFAULT 200";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_err();
        let err = result.output_msg();
        assert_eq!(
            err,
            "Invalid SQL syntax: sql parser error: Unexpected keyword, expect SET, got: `DROP`"
        );
    }
}
