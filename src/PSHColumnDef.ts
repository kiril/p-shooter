export default interface PSHColumnDef {
  name: string
  type: string
  /**
   * Dot path of the field inside the `json` blob that this column surfaces
   * (e.g. `address.geo.lat`). Index columns are SQLite *generated* columns
   * computed from `json` via json_extract, so the path is what defines the
   * column -- see PSHIndexing.toGeneratedColumnSQL.
   *
   * Absent on the three fixed columns (`id`, `json`, `date`), which are real
   * stored columns and aren't derived from anything.
   */
  path?: string
}
