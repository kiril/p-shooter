/**
 * No `preset: 'react-native'` here on purpose: react-native's bundled jest
 * preset targets jest-mock's Jest 29 API and breaks outright under Jest 30
 * (`this._moduleMocker.clearMocksOnScope is not a function`) -- with no
 * tests in the repo, nobody had run `pnpm test` far enough to see it fail
 * at the framework level, before any test code even loads.
 *
 * None of this library's own code touches native RN modules (Image,
 * NativeModules, Animated, etc), which is what that preset's mocks are
 * for -- `useFresh` is a plain hook exercised directly with
 * `react-test-renderer`, so the preset was never actually needed here.
 */
module.exports = {
  testEnvironment: 'node',
  transform: {
    '^.+\\.tsx?$': ['ts-jest', { tsconfig: 'tsconfig.eslint.json' }],
  },
  moduleFileExtensions: ['ts', 'tsx', 'js', 'jsx', 'json'],
  testMatch: ['**/tests/**/*.(test|spec).(ts|tsx|js)'],
  testPathIgnorePatterns: ['/node_modules/', '/tests/support/'],
  collectCoverageFrom: [
    'src/**/*.{ts,tsx}',
    '!src/**/*.d.ts',
    // A thin adapter directly over the react-native-sqlite-2 native module --
    // it only runs inside a real RN runtime, so it's exercised by the
    // testability seam (PSHSQLDriver/FakeSQLite) rather than directly. See
    // the comment on PSHDatabase.connect().
    '!src/PSHSQLiteWrapper.ts',
    // Pure re-export manifest, no logic of its own to cover.
    '!src/index.ts',
    '!src/node.ts',
  ],
  coverageThreshold: {
    global: {
      lines: 75,
      branches: 65,
      functions: 75,
      statements: 75,
    },
  },
};
