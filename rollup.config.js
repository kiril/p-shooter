import typescript from '@rollup/plugin-typescript';
import resolve from '@rollup/plugin-node-resolve';
import commonjs from '@rollup/plugin-commonjs';
import dts from 'rollup-plugin-dts';
import { createRequire } from 'module';

const pkg = createRequire(import.meta.url)('./package.json');

// Everything declared as a dependency or peer dependency stays external, so it
// is resolved from the consumer's node_modules rather than copied into this
// bundle. Listing only react/react-native meant the rest were *inlined*:
// react-native-sqlite-2 and @op-engineering/op-sqlite -- both native-module
// wrappers -- were being baked into dist/. That ships a second, frozen copy of
// a native binding's JS shim, which then version-skews against the one the app
// actually installed and configured. For op-sqlite that is especially bad,
// since whether it is built against SQLCipher is decided by the app's own
// build configuration.
//
// The RegExp form (rather than exact strings) is deliberate: it also catches
// deep imports like `underscore/modules/get.js`, which an exact-match list
// silently fails to externalize.
const external = [
  ...Object.keys(pkg.dependencies || {}),
  ...Object.keys(pkg.peerDependencies || {}),
].map(name => new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}(/.*)?$`));

export default [
  // ES modules build
  {
    input: 'src/index.ts',
    external,
    output: {
      file: 'dist/index.esm.js',
      format: 'esm',
      sourcemap: true,
      // PSHDatabase.connect() lazy-loads PSHSQLiteWrapper via dynamic
      // import() so that merely importing PSHDatabase (as tests do) doesn't
      // pull in the react-native-sqlite-2 native module. Rollup requires
      // this when bundling to a single output file rather than a directory.
      inlineDynamicImports: true
    },
    plugins: [
      resolve(),
      commonjs(),
      // declaration/declarationMap off here: the third config below builds the
      // public types with rollup-plugin-dts, and leaving these on made the
      // typescript plugin ALSO emit dist/index.d.ts plus a per-module .d.ts and
      // .d.ts.map for every source file. Two plugins writing the same
      // dist/index.d.ts only worked because the dts config happens to run last,
      // and the per-module files shipped as 50+ unused files in the tarball.
      typescript({ tsconfig: './tsconfig.json', declaration: false, declarationMap: false })
    ]
  },
  // CommonJS build
  {
    input: 'src/index.ts',
    external,
    output: {
      file: 'dist/index.cjs.js',
      format: 'cjs',
      sourcemap: true,
      inlineDynamicImports: true
    },
    plugins: [
      resolve(),
      commonjs(),
      // declaration/declarationMap off here: the third config below builds the
      // public types with rollup-plugin-dts, and leaving these on made the
      // typescript plugin ALSO emit dist/index.d.ts plus a per-module .d.ts and
      // .d.ts.map for every source file. Two plugins writing the same
      // dist/index.d.ts only worked because the dts config happens to run last,
      // and the per-module files shipped as 50+ unused files in the tarball.
      typescript({ tsconfig: './tsconfig.json', declaration: false, declarationMap: false })
    ]
  },
  // Type definitions
  {
    input: 'src/index.ts',
    output: {
      file: 'dist/index.d.ts',
      format: 'esm'
    },
    plugins: [dts()]
  },
  // `p-shooter/node`: the Node/Electron driver. A separate bundle so that the
  // main entry never mentions its native module -- Metro resolves dynamic
  // import() targets at build time, whether or not they ever run.
  {
    input: 'src/node.ts',
    external,
    output: {
      file: 'dist/node.cjs.js',
      format: 'cjs',
      sourcemap: true,
      inlineDynamicImports: true
    },
    plugins: [
      resolve(),
      commonjs(),
      typescript({ tsconfig: './tsconfig.json', declaration: false, declarationMap: false })
    ]
  },
  {
    input: 'src/node.ts',
    output: {
      file: 'dist/node.d.ts',
      format: 'esm'
    },
    plugins: [dts()]
  }
];