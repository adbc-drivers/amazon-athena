// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use driverbase::error::ErrorHelper as _;

const MAX_NESTING_DEPTH: usize = 100;
const POINT: u32 = 1;
const LINESTRING: u32 = 2;
const POLYGON: u32 = 3;
const MULTIPOINT: u32 = 4;
const MULTILINESTRING: u32 = 5;
const MULTIPOLYGON: u32 = 6;
const GEOMETRYCOLLECTION: u32 = 7;
const Z: u32 = 1000;
const M: u32 = 2000;
const ZM: u32 = 3000;

pub(crate) fn wkb_from_wkt(text: &str) -> Result<Vec<u8>> {
    let mut parser = Parser {
        text: text.as_bytes(),
        index: 0,
        out: Vec::new(),
    };
    parser
        .geometry(0, 0)
        .and_then(|_| parser.end())
        .map(|_| parser.out)
        .map_err(|_| {
            ErrorHelper::invalid_data()
                .context("parse geometry value")
                .message(format!("malformed WKT {text:?}"))
                .to_adbc()
        })
}

struct Malformed;

type Parsed<T> = std::result::Result<T, Malformed>;

type Coordinate = Vec<f64>;
type Coordinates = Vec<Coordinate>;
type Rings = Vec<Coordinates>;

struct Parser<'a> {
    text: &'a [u8],
    index: usize,
    out: Vec<u8>,
}

impl Parser<'_> {
    fn end(&self) -> Parsed<()> {
        if self.index == self.text.len() {
            Ok(())
        } else {
            Err(Malformed)
        }
    }

    fn geometry(&mut self, inherited_dimension: u32, depth: usize) -> Parsed<()> {
        if depth > MAX_NESTING_DEPTH {
            return Err(Malformed);
        }
        let kind = self.shape_kind()?;
        self.require(b" ")?;
        let dimension = self.dimension(inherited_dimension)?;
        self.header(kind, dimension);
        if self.consume(b"EMPTY") {
            self.empty(kind, dimension);
        } else {
            match kind {
                POINT => {
                    self.require(b"(")?;
                    let point = self.coordinate(dimension)?;
                    self.write_coordinate(&point);
                    self.require(b")")?;
                }
                LINESTRING => {
                    let line = self.coordinates(dimension)?;
                    self.write_coordinates(&line);
                }
                POLYGON => {
                    let rings = self.rings(dimension)?;
                    self.write_polygon(&rings);
                }
                MULTIPOINT => self.multi(POINT, dimension, Self::coordinate, |parser, point| {
                    parser.write_coordinate(point)
                })?,
                MULTILINESTRING => {
                    self.multi(LINESTRING, dimension, Self::coordinates, |parser, line| {
                        parser.write_coordinates(line)
                    })?
                }
                MULTIPOLYGON => self.multi(POLYGON, dimension, Self::rings, |parser, rings| {
                    parser.write_polygon(rings)
                })?,
                _ => self.collection(dimension, depth)?,
            }
        }
        Ok(())
    }

    fn shape_kind(&mut self) -> Parsed<u32> {
        let start = self.index;
        self.index += self.text[start..]
            .iter()
            .position(|byte| !byte.is_ascii_uppercase())
            .unwrap_or(self.text.len() - start);
        match &self.text[start..self.index] {
            b"POINT" => Ok(POINT),
            b"LINESTRING" => Ok(LINESTRING),
            b"POLYGON" => Ok(POLYGON),
            b"MULTIPOINT" => Ok(MULTIPOINT),
            b"MULTILINESTRING" => Ok(MULTILINESTRING),
            b"MULTIPOLYGON" => Ok(MULTIPOLYGON),
            b"GEOMETRYCOLLECTION" => Ok(GEOMETRYCOLLECTION),
            _ => Err(Malformed),
        }
    }

    fn dimension(&mut self, inherited_dimension: u32) -> Parsed<u32> {
        let explicit_dimension = if self.consume(b"ZM ") {
            ZM
        } else if self.consume(b"Z ") {
            Z
        } else if self.consume(b"M ") {
            M
        } else {
            0
        };
        match (explicit_dimension, inherited_dimension) {
            (0, inherited) => Ok(inherited),
            (explicit, 0) => Ok(explicit),
            (explicit, inherited) if explicit == inherited => Ok(explicit),
            _ => Err(Malformed),
        }
    }

    fn coordinate_count(dimension: u32) -> usize {
        match dimension {
            0 => 2,
            ZM => 4,
            _ => 3,
        }
    }

    fn empty(&mut self, kind: u32, dimension: u32) {
        if kind == POINT {
            for _ in 0..Self::coordinate_count(dimension) {
                self.out.extend_from_slice(&f64::NAN.to_le_bytes());
            }
        } else {
            self.write_count(0);
        }
    }

    fn sequence<T>(
        &mut self,
        dimension: u32,
        item: impl Fn(&mut Self, u32) -> Parsed<T>,
    ) -> Parsed<Vec<T>> {
        self.require(b"(")?;
        let mut items = vec![item(self, dimension)?];
        while self.consume(b", ") {
            items.push(item(self, dimension)?);
        }
        self.require(b")")?;
        Ok(items)
    }

    fn multi<T>(
        &mut self,
        child: u32,
        dimension: u32,
        parse: fn(&mut Self, u32) -> Parsed<T>,
        write: fn(&mut Self, &T),
    ) -> Parsed<()> {
        let members = self.sequence(dimension, |parser, dimension| {
            parser.member(dimension, parse)
        })?;
        self.write_count(members.len());
        for member in &members {
            self.header(child, dimension);
            match member {
                Some(member) => write(self, member),
                None => self.empty(child, dimension),
            }
        }
        Ok(())
    }

    fn member<T>(
        &mut self,
        dimension: u32,
        item: fn(&mut Self, u32) -> Parsed<T>,
    ) -> Parsed<Option<T>> {
        if self.consume(b"EMPTY") {
            Ok(None)
        } else {
            item(self, dimension).map(Some)
        }
    }

    fn coordinates(&mut self, dimension: u32) -> Parsed<Coordinates> {
        self.sequence(dimension, Self::coordinate)
    }

    fn rings(&mut self, dimension: u32) -> Parsed<Rings> {
        self.sequence(dimension, Self::coordinates)
    }

    fn collection(&mut self, dimension: u32, depth: usize) -> Parsed<()> {
        self.require(b"(")?;
        let count_position = self.out.len();
        self.write_count(0);
        let mut count: usize = 0;
        loop {
            self.geometry(dimension, depth + 1)?;
            count += 1;
            if !self.consume(b", ") {
                break;
            }
        }
        self.require(b")")?;
        self.out[count_position..count_position + 4].copy_from_slice(&count_bytes(count));
        Ok(())
    }

    fn coordinate(&mut self, dimension: u32) -> Parsed<Coordinate> {
        let mut coordinate = Vec::with_capacity(Self::coordinate_count(dimension));
        for ordinal in 0..Self::coordinate_count(dimension) {
            if ordinal > 0 {
                self.require(b" ")?;
            }
            coordinate.push(self.number()?);
        }
        Ok(coordinate)
    }

    fn number(&mut self) -> Parsed<f64> {
        let start = self.index;
        self.index += self.text[start..]
            .iter()
            .position(|byte| matches!(byte, b' ' | b',' | b')'))
            .unwrap_or(self.text.len() - start);
        let token = std::str::from_utf8(&self.text[start..self.index]).map_err(|_| Malformed)?;
        match token {
            "inf" => Ok(f64::INFINITY),
            "-inf" => Ok(f64::NEG_INFINITY),
            "nan" => Ok(f64::NAN),
            "-nan" => Ok(-f64::NAN),
            _ if is_plain_number(token) => token
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .ok_or(Malformed),
            _ => Err(Malformed),
        }
    }

    fn write_coordinates(&mut self, coordinates: &[Coordinate]) {
        self.write_count(coordinates.len());
        coordinates
            .iter()
            .for_each(|coordinate| self.write_coordinate(coordinate));
    }

    fn write_coordinate(&mut self, coordinate: &[f64]) {
        coordinate
            .iter()
            .for_each(|value| self.out.extend_from_slice(&value.to_le_bytes()));
    }

    fn write_polygon(&mut self, rings: &[Coordinates]) {
        self.write_count(rings.len());
        rings.iter().for_each(|ring| self.write_coordinates(ring));
    }

    fn header(&mut self, kind: u32, dimension: u32) {
        self.out.push(1);
        self.out
            .extend_from_slice(&(kind + dimension).to_le_bytes());
    }

    fn write_count(&mut self, count: usize) {
        self.out.extend_from_slice(&count_bytes(count));
    }

    fn require(&mut self, expected: &[u8]) -> Parsed<()> {
        if self.consume(expected) {
            Ok(())
        } else {
            Err(Malformed)
        }
    }

    fn consume(&mut self, expected: &[u8]) -> bool {
        if self.text[self.index..].starts_with(expected) {
            self.index += expected.len();
            true
        } else {
            false
        }
    }
}

fn count_bytes(count: usize) -> [u8; 4] {
    u32::try_from(count).unwrap_or(u32::MAX).to_le_bytes()
}

fn is_plain_number(token: &str) -> bool {
    let unsigned = token.strip_prefix('-').unwrap_or(token);
    let (mantissa, exponent) = match unsigned.split_once('e') {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (unsigned, None),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (mantissa, None),
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    digits(integer)
        && fraction.is_none_or(digits)
        && exponent
            .is_none_or(|exponent| digits(exponent.strip_prefix(['+', '-']).unwrap_or(exponent)))
}
