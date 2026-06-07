import 'dotenv/config';
import express from 'express';
import { Sequelize } from 'sequelize';
import { Queue, Worker } from 'bullmq';

import IORedis from 'ioredis';

import { setTimeout } from 'node:timers/promises';



const sequelize = new Sequelize(process.env.DB_NAME, process.env.DB_USERNAME, process.env.DB_PASSWORD, {
    host: process.env.DB_HOST,
    dialect: 'mysql'
});


const myQueue = new Queue('myQueueTesting');

async function addJobs(){
    let testing1 = await myQueue.add('myJobName', {foo: 'bar'});
    console.log('testing1');
    // console.log(testing1);
    let testing2 = await myQueue.add('myJobName', {qux: 'baz'});
    console.log('testing2');
    // console.log(testing2);
}


async function addFailedJobs(){
    let testing1 = await myQueue.add('myJobNameFAILEDTESTING', {testing: "failed"});
    console.log('testing1 Failed');
    // console.log(testing1);
    let testing2 = await myQueue.add('myJobName', {qux: 'baz'});
    console.log('testing2');
    // console.log(testing2);
}

const redisConnection = new IORedis({maxRetriesPerRequest: null});

const worker = new Worker(
    'myQueueTesting',
    async job =>{
        console.log(job.data);
        if(job.data.testing === 'failed') throw new Error("failed jobs testing");
        
        await setTimeout(5000); // temp
    },
    { connection: redisConnection },
);

worker.on('completed', job => {
    console.log("worker.on('completed', job => {}");
    console.log(job.id+' has completed.');
});

worker.on('failed', (job, error) => {
    console.log("worker.on('failed', (job, error) => {}");
    console.log(job.id+' has failed with '+error.message);
});


const app = express();
const port = 3000;

app.get('/', async (req, res) => {
    let testing = (await sequelize.query(
        'select * from table_testing where accountcode = ?',
        {
            replacements: [
                123
            ]
        }
    ))[0];
    res.json({testing:testing[0]});
});


app.get('/add-jobs', async (req, res) => {
    
    await addJobs();

    res.json({testing:'Jobs added'});
});

app.get('/add-failed-jobs', async (req, res) => {
    
    await addFailedJobs();

    res.status(500).json({testing:'Failed Jobs added'});
});


app.get('/view-jobs', async (req, res) => {
    // const jobsList = await myQueue.getJobs([
    //     'waiting',
    //     'active',
    //     'completed',
    //     'failed'
    // ]);
    let jobsList = await myQueue.getJobs();
    res.json(jobsList);
});


app.get('/view-jobs/waiting', async (req, res) => {
    const jobsList = await myQueue.getJobs([
        'waiting'
    ]);
    res.json(jobsList);
});


app.get('/view-jobs/active', async (req, res) => {
    const jobsList = await myQueue.getJobs([
        'active'
    ]);
    res.json(jobsList);
});


app.get('/view-jobs/completed', async (req, res) => {
    const jobsList = await myQueue.getJobs([
        'completed'
    ]);
    res.json(jobsList);
});


app.get('/view-jobs/failed', async (req, res) => {
    const jobsList = await myQueue.getJobs([
        'failed'
    ]);
    res.json(jobsList);
});



try {
    await sequelize.authenticate();
    console.log('Connection has been established successfully.');
    app.listen(port, async () => {
        console.log('listening to port: '+port.toString());
    });
}catch (error){
    console.error('Unable to connect to the database:', error);
}