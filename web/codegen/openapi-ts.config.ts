import { defineConfig } from '@hey-api/openapi-ts';

// The server's OpenAPI document (`ottla openapi`) to a typed client: one function per operationId.
export default defineConfig({
  input: '../../openapi.json',
  output: '../src/client',
  plugins: [
    // Errors throw; base URL, query encoding and interceptors come from src/hey-api.ts.
    { name: '@hey-api/client-fetch', throwOnError: true, baseUrl: false, runtimeConfigPath: '../src/hey-api' },
    '@hey-api/typescript',
    // The session cookie goes along by itself.
    { name: '@hey-api/sdk', responseStyle: 'data', auth: false },
  ],
});
