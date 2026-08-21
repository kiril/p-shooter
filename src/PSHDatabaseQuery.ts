export type PSHDatabaseQueryOperator = '=' | '>' | '<' | '>=' | '<=' | '!=' | 'in' | 'not in' | 'like'
export type PSHDatabaseQueryValue = string | number | boolean | null
// 'in'/'not in' operate on a list; every other operator operates on a single value.
export type PSHDatabaseQueryOperand = PSHDatabaseQueryValue | PSHDatabaseQueryValue[]
export type PSHDatabaseQueryCondition = [PSHDatabaseQueryOperator, PSHDatabaseQueryOperand] | PSHDatabaseQueryValue
type PSHDatabaseQuery = Record<string,PSHDatabaseQueryCondition>
export default PSHDatabaseQuery