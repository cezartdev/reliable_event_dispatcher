const path = require('node:path');
const {
	RunScriptWebpackPlugin,
} = require('run-script-webpack-plugin');
const { rspack } = require('@rspack/core');

/**
 * @param {'gateway' | 'worker'} appName
 * @param {boolean} isDev
 * @returns {import('@rspack/cli').Configuration}
 */
function createConfig(appName, isDev = false) {
	const entryPath = `./apps/${appName}/src/main.ts`;
	const outputPath = path.resolve(
		__dirname,
		`dist/apps/${appName}`,
	);

	// Dependencias opcionales de NestJS que se cargan dinámicamente
	// Solo se requieren si usas ese transporte/feature específico
	// Las externalizamos para evitar errores de bundling
	const optionalNestDependencies = [
		// Transportes alternativos (no usamos estos)
		'@grpc/grpc-js',
		'@grpc/proto-loader',
		'kafkajs',
		'mqtt',
		'ioredis',
		'amqplib',
		'amqp-connection-manager',
		// Websockets (no usamos)
		'@nestjs/websockets',
		'@nestjs/websockets/socket-module',
		// Validación/Transformación (opcionales)
		'class-validator',
		'class-transformer',
		// Cache (opcional)
		'cache-manager',
		// GraphQL (opcional)
		'@nestjs/graphql',
		'@apollo/server',
	];

	return {
		context: __dirname,
		target: 'node',
		mode: isDev ? 'development' : 'production',
		devtool: isDev ? 'source-map' : false,
		watch: isDev,
		entry: {
			main: [entryPath],
		},
		output: {
			path: outputPath,
			filename: 'main.js',
			clean: true,
		},
		resolve: {
			extensions: ['.ts', '.js', '.json'],
			tsConfig: path.resolve(__dirname, 'tsconfig.json'),
		},
		module: {
			rules: [
				{
					test: /\.ts$/,
					exclude: /node_modules/,
					use: {
						loader: 'builtin:swc-loader',
						options: {
							jsc: {
								parser: {
									syntax: 'typescript',
									decorators: true,
								},
								transform: {
									legacyDecorator: true,
									decoratorMetadata: true,
								},
								target: 'es2023',
							},
						},
					},
				},
			],
		},
		optimization: {
			minimize: !isDev,
			minimizer: [
				new rspack.SwcJsMinimizerRspackPlugin({
					minimizerOptions: {
						compress: {
							keep_classnames: true,
							keep_fnames: true,
						},
						mangle: {
							keep_classnames: true,
							keep_fnames: true,
						},
					},
				}),
			],
		},
		plugins: [
			// Banner para indicar que es un bundle standalone
			!isDev &&
			new rspack.BannerPlugin({
				banner: '/* Bundled with rspack - standalone build */',
				raw: true,
			}),
			isDev &&
			new RunScriptWebpackPlugin({
				name: 'main.js',
				autoRestart: true,
			}),
		].filter(Boolean),
		externalsType: 'commonjs',
		externals: [
			({ request }, callback) => {
				// En desarrollo: externalizar todo node_modules para velocidad
				if (isDev) {
					if (
						!request.startsWith('.') &&
						!request.startsWith('/') &&
						!path.isAbsolute(request) &&
						/^[a-z@]/.test(request)
					) {
						return callback(null, `commonjs ${request}`);
					}
					return callback();
				}

				// En producción: solo externalizar dependencias opcionales de NestJS
				// que se cargan dinámicamente y no necesitamos
				const moduleName = request.startsWith('@')
					? request.split('/').slice(0, 2).join('/')
					: request.split('/')[0];

				if (optionalNestDependencies.includes(moduleName)) {
					// Retornar un módulo vacío para dependencias opcionales
					return callback(null, `commonjs ${request}`);
				}

				// Todo lo demás se bundlea
				callback();
			},
		],
		// Ignorar warnings de require dinámicos (NestJS los usa internamente)
		ignoreWarnings: [/Critical dependency/],
	};
}

module.exports = (env) => {
	const app = env?.app || 'gateway';
	const isDev = env?.dev === 'true' || env?.dev === true;
	return createConfig(app, isDev);
};
