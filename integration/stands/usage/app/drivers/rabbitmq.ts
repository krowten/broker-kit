// The RabbitMQ driver page: the setup snippet against a real broker.
import { exercise } from './exercise.ts';

// #region rabbitmq-setup
import rhea from 'rhea';
import { rabbitmq } from 'broker-kit/rabbitmq';

const driver = rabbitmq({
	connect: () =>
		rhea.connect({
			host: 'localhost',
			port: 5672,
			username: 'user',
			password: 'password',
			// rhea drops a connection on which nothing arrived for twice this long (20 s).
			idle_time_out: 10_000
		}),
	prefix: 'myapp'
});
// #endregion

await exercise(driver, 'rabbitmq');
console.log('rabbitmq: ok');
