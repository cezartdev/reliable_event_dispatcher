import { Module } from '@nestjs/common';
import { ConsumerService } from './consumer.service';
import { WorkerController } from './worker.controller';
import { WorkerService } from './worker.service';

@Module({
	imports: [],
	controllers: [WorkerController],
	providers: [WorkerService, ConsumerService],
})
export class WorkerModule {}
